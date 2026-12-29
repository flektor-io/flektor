use crate::contracts::configuration::DecisionBudgetConfig;
use crate::contracts::ports::{BlobOffloadConfig, EventDeliveryPolicy, RuntimePort};
use crate::contracts::telemetry::{DecisionTraceLevel, DecisionTraceLimits};
use crate::domain::state::RetentionPolicy;
use crate::domain::utils::JsonMap;
use crate::domain::workflow::LimitSet;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fmt::Debug as FmtDebug;
use std::fmt::Formatter as FmtFormatter;
use std::fmt::Result as FmtResult;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Names an adapter selected by Host composition.
pub struct AdapterRef {
    /// Stable adapter name from the Host configuration.
    pub name: String,
}

impl AdapterRef {
    /// Creates a reference to the named adapter.
    pub fn new(name: impl Into<String>) -> Self {
        Self { name: name.into() }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct LaneBindingConfig {
    pub name: String,
    pub max_concurrent: Option<usize>,
    pub limits: Option<LimitSet>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
/// Worker labels, capabilities, and locality used for placement.
pub struct WorkerBindingConfig {
    /// Labels used to match worker placement selectors.
    pub labels: JsonMap,
    /// Capabilities advertised by the worker binding.
    pub capabilities: Vec<String>,
    /// Optional locality hint used for placement decisions.
    pub locality: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct ProfileBindingConfig {
    pub id: String,
    pub version: Option<u64>,
    pub namespace: Option<String>,
    pub config: JsonMap,
}

#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct OperationBindingConfig {
    pub name: String,
    pub endpoint: Option<String>,
    #[serde(default)]
    pub token: Option<String>,
    #[serde(default = "default_operation_version")]
    pub version: u32,
}

impl FmtDebug for OperationBindingConfig {
    fn fmt(&self, formatter: &mut FmtFormatter<'_>) -> FmtResult {
        formatter
            .debug_struct("OperationBindingConfig")
            .field("name", &self.name)
            .field("endpoint_configured", &self.endpoint.is_some())
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .field("version", &self.version)
            .finish()
    }
}

fn default_operation_version() -> u32 {
    1
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct BuiltinsConfig {
    pub all: bool,
    pub kinds: Vec<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct DecisionTraceConfig {
    pub adapter: Option<AdapterRef>,
    pub level: Option<DecisionTraceLevel>,
    pub limits: Option<DecisionTraceLimits>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
/// Connector name and adapter used to provide its capabilities.
pub struct ConnectorBindingConfig {
    /// Connector identifier.
    pub name: String,
    /// Adapter that provides the connector implementation.
    pub adapter: AdapterRef,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct PortBindingConfig {
    pub kind: String,
    pub adapter: AdapterRef,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RemotePortClass {
    Remotable,
    RemotableWithBudget,
    NonRemotable,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RemoteFailurePolicy {
    #[default]
    FailHost,
    RejectAdmission,
    UseDefault,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RemotePortConfig {
    pub kind: String,
    pub endpoint: String,
    pub class: RemotePortClass,
    #[serde(default)]
    pub deadline_ms: Option<u64>,
    #[serde(default)]
    pub failure_policy: RemoteFailurePolicy,
}

impl RemotePortConfig {
    pub fn validate(&self) -> Result<(), String> {
        let kind = self.kind.trim();
        if kind.is_empty() || self.endpoint.trim().is_empty() {
            return Err("remote port kind and endpoint must not be empty".into());
        }
        RuntimePort::parse(kind).map_err(|error| error.to_string())?;
        if matches!(self.class, RemotePortClass::NonRemotable) || matches!(kind, "id_generator") {
            return Err(format!("remote port \"{kind}\" is not remotable"));
        }
        if matches!(self.class, RemotePortClass::RemotableWithBudget)
            && !self.deadline_ms.is_some_and(|deadline| deadline > 0)
        {
            return Err(format!(
                "remote port \"{kind}\" requires a positive deadline_ms"
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct TrustRootConfig {
    pub key_id: String,
    pub ed25519_public_key: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct HostConfig {
    pub profiles: Vec<ProfileBindingConfig>,
    pub workers: Vec<WorkerBindingConfig>,
    pub lanes: Vec<LaneBindingConfig>,
    pub jobs: Option<AdapterRef>,
    pub operations: Vec<OperationBindingConfig>,
    pub builtins: Option<BuiltinsConfig>,
    pub authorization: Option<AdapterRef>,
    pub secrets: Option<AdapterRef>,
    pub trust_roots: Vec<TrustRootConfig>,
    pub limits: Option<LimitSet>,
    pub retention: Option<RetentionPolicy>,
    pub blob_offload: Option<BlobOffloadConfig>,
    pub event_delivery: Option<EventDeliveryPolicy>,
    pub decision_budget: Option<DecisionBudgetConfig>,
    pub decision_trace: Option<DecisionTraceConfig>,
    pub event_sink: Option<AdapterRef>,
    pub span_sink: Option<AdapterRef>,
    pub log_sink: Option<AdapterRef>,
    pub extensions: Vec<String>,
    pub connector_ports: Vec<ConnectorBindingConfig>,
    pub ports: Vec<PortBindingConfig>,
    pub remote_ports: Vec<RemotePortConfig>,
    pub resources: Vec<AdapterRef>,
}

impl HostConfig {
    pub fn from_json(value: Value) -> Result<Self, serde_json::Error> {
        serde_json::from_value(value)
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: host config is serializable."
    )]
    pub fn to_json(&self) -> Value {
        serde_json::to_value(self).expect("host config is serializable")
    }
}

#[cfg(test)]
mod tests {
    use super::OperationBindingConfig;
    use crate::engine_core::host::config::{
        AdapterRef, HostConfig, RemoteFailurePolicy, RemotePortClass, RemotePortConfig,
    };

    fn remote(class: RemotePortClass, deadline_ms: Option<u64>) -> RemotePortConfig {
        RemotePortConfig {
            kind: "state".into(),
            endpoint: "https://adapter.example/state".into(),
            class,
            deadline_ms,
            failure_policy: RemoteFailurePolicy::FailHost,
        }
    }

    #[test]
    fn budgeted_remote_ports_require_a_positive_deadline() {
        assert!(
            remote(RemotePortClass::RemotableWithBudget, None)
                .validate()
                .is_err()
        );
        assert!(
            remote(RemotePortClass::RemotableWithBudget, Some(0))
                .validate()
                .is_err()
        );
        assert!(
            remote(RemotePortClass::RemotableWithBudget, Some(25))
                .validate()
                .is_ok()
        );
    }

    #[test]
    fn non_remotable_ports_are_rejected_before_registration() {
        assert!(
            remote(RemotePortClass::NonRemotable, Some(25))
                .validate()
                .is_err()
        );
        let mut id_generator = remote(RemotePortClass::Remotable, None);
        id_generator.kind = "id_generator".into();
        assert!(id_generator.validate().is_err());

        let mut clock = remote(RemotePortClass::Remotable, None);
        clock.kind = "clock".into();
        assert!(clock.validate().is_ok());
    }

    #[test]
    fn remote_port_config_round_trips_as_camel_case_json() {
        let config = remote(RemotePortClass::RemotableWithBudget, Some(25));
        let value = serde_json::to_value(&config).expect("serialize remote config");
        assert_eq!(value["deadlineMs"], 25);
        assert_eq!(value["failurePolicy"], "fail_host");
        let decoded: RemotePortConfig =
            serde_json::from_value(value).expect("decode remote config");
        assert_eq!(decoded, config);
    }

    #[test]
    fn empty_remote_kind_or_endpoint_is_rejected() {
        let mut config = remote(RemotePortClass::Remotable, None);
        config.kind.clear();
        assert!(config.validate().is_err());
        config.kind = "state".into();
        config.endpoint = " ".into();
        assert!(config.validate().is_err());
    }

    #[test]
    fn host_configuration_round_trips_through_json() {
        let config = HostConfig {
            jobs: Some(AdapterRef::new("jobs")),
            extensions: vec!["acme.extension".into()],
            ..HostConfig::default()
        };
        let encoded = config.to_json();
        let decoded = HostConfig::from_json(encoded).expect("host config");
        assert_eq!(decoded.jobs, config.jobs);
        assert_eq!(decoded.extensions, config.extensions);
    }

    #[test]
    fn operation_binding_debug_redacts_credentials() {
        let binding = OperationBindingConfig {
            name: "remote-op".into(),
            endpoint: Some("https://operator.example".into()),
            token: Some("operation-token-secret".into()),
            version: 1,
        };

        let debug = format!("{binding:?}");

        assert!(debug.contains("<redacted>"));
        assert!(!debug.contains("operation-token-secret"));
    }
}
