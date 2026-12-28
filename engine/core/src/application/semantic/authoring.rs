//! Versioned workflow authoring input and its deterministic normalization.
//!
//! This module owns authoring wire types, fragment expansion, validation, and
//! canonical digests. Conversion into the executable workflow model is handled
//! by [`super::AuthoringConverter`].

use serde::de::Error as DeError;
use std::collections::{BTreeMap, BTreeSet};
use std::mem::take as MemTake;

use crate::contracts::telemetry::{MetricsPolicy, NodeMetricsPolicy};
use crate::domain::context::{ProfileSelector, WorkerSelector};
use crate::domain::node::{
    Breakpoint, CachePolicy, CancelOn, CircuitBreakerPolicy, FlowControl, NodeDispatch,
    OnBudgetExhausted, OnFailure, OnMaxAttempts, OnSkip, RepeatPolicy, RetryPolicy,
    SimulationConfig,
};
use crate::domain::utils::{SUPPORTED_DSL_RANGE, Version};
use crate::domain::workflow::{
    CompletionPolicy, DecisionContract, DeferSpec, Edge, EventCatalog, InvocationTrigger,
    MessageHandlerDefinition, NodeTracePolicy, NullComparisonMode, ToolPin, WorkflowFunction,
    WorkflowGuardrails, WorkflowPolicies, WorkflowTracePolicy,
};
use crate::domain::workflow::{SchemaLimits, SchemaValidator};
use crate::semantic::contracts::{LimitViolation, ResourceLimits};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

mod compaction;
mod diagnostics;
mod fragments;
mod guardrails;
mod routing;
mod validation;

pub use compaction::{GraphCompactionAnalysis, GraphCompactionSummary, GraphCompactionWarning};
use fragments::*;
pub use guardrails::{AuthoringDiagnosticSeverity, GUARDRAIL_RULE_SET};

/// Current version of the transport-neutral workflow authoring API.
pub const AUTHORING_API_VERSION: &str = "1.0.0";
/// Supported authoring API version range.
pub const SUPPORTED_AUTHORING_API_RANGE: &str = "1.0.x";

/// Reports whether an authoring API version is supported by this engine.
pub fn is_supported_authoring_api_version(value: &str) -> bool {
    value
        .parse::<Version>()
        .is_ok_and(|version| SUPPORTED_DSL_RANGE.contains(version))
}

/// A versioned, transport-neutral workflow definition authored by users.
///
/// Parsing and validation are separate: [`AuthoringWorkflow::parse`] enforces
/// wire shape and resource limits, while [`AuthoringWorkflow::validate`]
/// checks authoring rules and produces stable diagnostics. Fragment expansion
/// returns a new value, leaving the source document untouched. Digests use
/// canonical JSON and a versioned domain prefix.
///
/// # Errors
///
/// [`AuthoringWorkflow::parse`] returns diagnostics for malformed input or
/// exceeded limits; [`AuthoringWorkflow::validate`] reports invalid authoring
/// constructs in its returned vector.
///
/// # Examples
///
/// ```
/// use flektor_core::application::semantic::{AuthoringWorkflow, ResourceLimits};
///
/// let source = br#"{
///   "apiVersion":"1.0.0",
///   "workflow":{"id":"example","entry":["start"]},
///   "nodes":[{"id":"start","operation":"core.mapping","input":{}}]
/// }"#;
/// let workflow = AuthoringWorkflow::parse(source, ResourceLimits::default()).unwrap();
/// assert!(workflow.validate(ResourceLimits::default()).is_empty());
/// assert!(workflow.digest().starts_with("sha256:"));
/// ```
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AuthoringWorkflow {
    pub api_version: String,
    pub workflow: WorkflowMetadata,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_catalog: Option<EventCatalog>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consts: Option<Vec<BTreeMap<String, Value>>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub lets: Vec<BTreeMap<String, Value>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub includes: Vec<DocumentInclude>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub fragments: BTreeMap<String, AuthoringFragment>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub defers: Vec<DeferSpec>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub handlers: Vec<MessageHandlerDefinition>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub tools: BTreeMap<String, ToolPin>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub functions: Vec<WorkflowFunction>,
    #[serde(
        default,
        skip_serializing_if = "BTreeMap::is_empty",
        with = "policy_wire::retry_profiles"
    )]
    pub retry_profiles: BTreeMap<String, RetryPolicy>,
    #[serde(deserialize_with = "deserialize_authoring_nodes")]
    pub nodes: Vec<AuthoringNode>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub edges: Vec<Edge>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edges_exhaustive: Option<bool>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Import declaration that selects reusable sections from another document.
pub struct DocumentInclude {
    #[serde(rename = "ref")]
    /// Workflow reference used to resolve the imported document.
    pub reference: String,
    /// Sections copied from the referenced document.
    pub bring: Vec<IncludeSection>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Authoring sections that can be imported from another workflow document.
pub enum IncludeSection {
    /// Imports the referenced workflow constants.
    Consts,
    /// Imports sensitive-data declarations.
    SensitiveData,
    /// Imports named retry profiles.
    RetryProfiles,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AuthoringFragment {
    #[serde(default)]
    pub params_schema: Value,
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "deserialize_authoring_nodes"
    )]
    pub nodes: Vec<AuthoringNode>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub edges: Vec<Edge>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkflowMetadata {
    pub id: String,
    pub entry: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_schema: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sensitive_data: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completion_policy: Option<CompletionPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response_node: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metrics_policy: Option<MetricsPolicy>,
    #[serde(default, skip_serializing_if = "WorkflowPolicies::is_empty")]
    pub policies: WorkflowPolicies,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_profile: Option<ProfileSelector>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placement: Option<WorkerSelector>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub guardrails: Option<WorkflowGuardrails>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub null_comparison_mode: Option<NullComparisonMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision_contract: Option<DecisionContract>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision_budget_ms: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_budget_exhausted: Option<OnBudgetExhausted>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace: Option<WorkflowTracePolicy>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub invocation_triggers: Vec<InvocationTrigger>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_fan_out: Option<u32>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AuthoringNode {
    pub id: String,
    #[serde(
        default = "default_fragment_operation",
        skip_serializing_if = "is_fragment_operation"
    )]
    pub operation: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fragment: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub with: BTreeMap<String, Value>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub hermetic: bool,
    #[serde(default)]
    pub input: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancel_on: Option<CancelOn>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub flow_control: Option<FlowControl>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub breakpoint: Option<Breakpoint>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[serde(with = "policy_wire::retry")]
    pub retries: Option<RetryPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry: Option<RetrySelection>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[serde(with = "policy_wire::cache")]
    pub cache: Option<CachePolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[serde(with = "policy_wire::circuit_breaker")]
    pub circuit_breaker: Option<CircuitBreakerPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compensate_with: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub acknowledge_duplicate_effects: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub costly_subject_call: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_failure: Option<OnFailure>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_skip: Option<OnSkip>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[serde(with = "policy_wire::repeat")]
    pub repeat: Option<RepeatPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub precondition: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placement: Option<WorkerSelector>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dispatch: Option<NodeDispatch>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace: Option<NodeTracePolicy>,
    /// Optional node metric declarations and selections.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metrics: Option<NodeMetricsPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[serde(with = "policy_wire::simulation")]
    pub simulation: Option<SimulationConfig>,
}

fn default_fragment_operation() -> String {
    "core.fragment".into()
}

fn is_fragment_operation(operation: &String) -> bool {
    operation == "core.fragment"
}

fn deserialize_authoring_nodes<'de, D>(deserializer: D) -> Result<Vec<AuthoringNode>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let values = Vec::<Value>::deserialize(deserializer)?;
    values
        .into_iter()
        .enumerate()
        .map(|(index, value)| {
            if value
                .as_object()
                .is_some_and(|object| object.contains_key("triggers"))
            {
                return Err(DeError::custom(format!(
                    "triggers_removed: nodes[{index}].triggers"
                )));
            }
            serde_json::from_value(value).map_err(DeError::custom)
        })
        .collect()
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RetrySelection {
    pub profile: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overrides: Option<RetryPolicyOverrides>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RetryPolicyOverrides {
    #[serde(default)]
    pub max_attempts: Option<u32>,
    #[serde(default)]
    pub backoff_ms: Option<u64>,
    #[serde(default)]
    pub max_backoff_ms: Option<u64>,
    #[serde(default)]
    pub backoff_multiplier: Option<f64>,
    #[serde(default)]
    pub on_max_attempts: Option<OnMaxAttempts>,
}

mod policy_wire {
    use super::OnMaxAttempts;
    use crate::domain::node::{
        CacheErrorPolicy, CacheKeyScope, CachePolicy, CircuitBreakerPolicy, OnRepeatLimit,
        RepeatMode, RepeatPolicy, RetryOn, RetryPolicy, SimulationConfig,
    };
    use serde::{Deserialize, Serialize};
    use serde_json::Value;

    #[derive(Deserialize, Serialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct RetryOnWire {
        #[serde(default)]
        http_statuses: Option<Vec<u16>>,
        #[serde(default)]
        error_codes: Option<Vec<String>>,
        #[serde(default)]
        transport_kinds: Option<Vec<String>>,
        #[serde(default)]
        domain_codes: Option<Vec<String>>,
    }

    impl From<&RetryOn> for RetryOnWire {
        fn from(value: &RetryOn) -> Self {
            Self {
                http_statuses: value.http_statuses.clone(),
                error_codes: value.error_codes.clone(),
                transport_kinds: value.transport_kinds.clone(),
                domain_codes: value.domain_codes.clone(),
            }
        }
    }

    impl From<RetryOnWire> for RetryOn {
        fn from(value: RetryOnWire) -> Self {
            Self {
                http_statuses: value.http_statuses,
                error_codes: value.error_codes,
                transport_kinds: value.transport_kinds,
                domain_codes: value.domain_codes,
            }
        }
    }

    #[derive(Deserialize, Serialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct RetryPolicyWire {
        max_attempts: u32,
        backoff_ms: u64,
        #[serde(default)]
        max_backoff_ms: Option<u64>,
        #[serde(default)]
        backoff_multiplier: Option<f64>,
        #[serde(default)]
        retry_on: Option<RetryOnWire>,
        #[serde(default)]
        on_max_attempts: OnMaxAttempts,
        #[serde(default)]
        max_next_delay_ms: Option<u64>,
        #[serde(default)]
        expiration_ms: Option<u64>,
        #[serde(default)]
        non_retryable: Option<Vec<String>>,
        #[serde(default)]
        retry_if: Option<serde_json::Map<String, serde_json::Value>>,
    }

    impl From<&RetryPolicy> for RetryPolicyWire {
        fn from(value: &RetryPolicy) -> Self {
            Self {
                max_attempts: value.max_attempts,
                backoff_ms: value.backoff_ms,
                max_backoff_ms: value.max_backoff_ms,
                backoff_multiplier: value.backoff_multiplier,
                retry_on: value.retry_on.as_ref().map(RetryOnWire::from),
                on_max_attempts: value.on_max_attempts,
                max_next_delay_ms: value.max_next_delay_ms,
                expiration_ms: value.expiration_ms,
                non_retryable: value.non_retryable.clone(),
                retry_if: value.retry_if.clone(),
            }
        }
    }

    impl From<RetryPolicyWire> for RetryPolicy {
        fn from(value: RetryPolicyWire) -> Self {
            Self {
                max_attempts: value.max_attempts,
                backoff_ms: value.backoff_ms,
                max_backoff_ms: value.max_backoff_ms,
                backoff_multiplier: value.backoff_multiplier,
                retry_on: value.retry_on.map(Into::into),
                on_max_attempts: value.on_max_attempts,
                max_next_delay_ms: value.max_next_delay_ms,
                expiration_ms: value.expiration_ms,
                non_retryable: value.non_retryable,
                retry_if: value.retry_if,
            }
        }
    }

    #[derive(Deserialize, Serialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct CachePolicyWire {
        key: Value,
        #[serde(default)]
        ttl_seconds: Option<u64>,
        #[serde(default)]
        condition: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        scope: Option<CacheKeyScope>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        namespace: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        on_error: Option<CacheErrorPolicy>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_value_bytes: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        store_when: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        expires_at: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_ttl_seconds: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        lookup_when: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        single_flight: Option<bool>,
    }

    impl From<&CachePolicy> for CachePolicyWire {
        fn from(value: &CachePolicy) -> Self {
            Self {
                key: value.key.clone(),
                ttl_seconds: value.ttl_seconds,
                condition: value.condition.clone(),
                scope: value.scope,
                namespace: value.namespace.clone(),
                on_error: value.on_error,
                max_value_bytes: value.max_value_bytes,
                store_when: value.store_when.clone(),
                expires_at: value.expires_at.clone(),
                max_ttl_seconds: value.max_ttl_seconds,
                lookup_when: value.lookup_when.clone(),
                single_flight: value.single_flight,
            }
        }
    }

    impl From<CachePolicyWire> for CachePolicy {
        fn from(value: CachePolicyWire) -> Self {
            Self {
                key: value.key,
                ttl_seconds: value.ttl_seconds,
                condition: value.condition,
                scope: value.scope,
                namespace: value.namespace,
                on_error: value.on_error,
                max_value_bytes: value.max_value_bytes,
                store_when: value.store_when,
                expires_at: value.expires_at,
                max_ttl_seconds: value.max_ttl_seconds,
                lookup_when: value.lookup_when,
                single_flight: value.single_flight,
            }
        }
    }

    #[derive(Deserialize, Serialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct CircuitBreakerPolicyWire {
        group: String,
        #[serde(default = "default_threshold")]
        threshold: u32,
        #[serde(default = "default_open_for_ms")]
        open_for_ms: u64,
        #[serde(default)]
        key: Option<Value>,
    }

    fn default_threshold() -> u32 {
        CircuitBreakerPolicy::DEFAULT_THRESHOLD
    }

    fn default_open_for_ms() -> u64 {
        CircuitBreakerPolicy::DEFAULT_OPEN_FOR_MS
    }

    impl From<&CircuitBreakerPolicy> for CircuitBreakerPolicyWire {
        fn from(value: &CircuitBreakerPolicy) -> Self {
            Self {
                group: value.group.clone(),
                threshold: value.threshold,
                open_for_ms: value.open_for_ms,
                key: value.key.clone(),
            }
        }
    }

    impl From<CircuitBreakerPolicyWire> for CircuitBreakerPolicy {
        fn from(value: CircuitBreakerPolicyWire) -> Self {
            Self {
                group: value.group,
                threshold: value.threshold,
                open_for_ms: value.open_for_ms,
                key: value.key,
            }
        }
    }

    #[derive(Deserialize, Serialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct RepeatPolicyWire {
        mode: RepeatMode,
        condition: serde_json::Map<String, serde_json::Value>,
        interval_ms: u64,
        #[serde(default)]
        backoff_multiplier: Option<f64>,
        #[serde(default)]
        max_interval_ms: Option<u64>,
        limit: u32,
        #[serde(default)]
        on_limit: OnRepeatLimit,
        #[serde(default)]
        jitter: Option<f64>,
    }

    impl From<&RepeatPolicy> for RepeatPolicyWire {
        fn from(value: &RepeatPolicy) -> Self {
            Self {
                mode: value.mode,
                condition: value.condition.clone(),
                interval_ms: value.interval_ms,
                backoff_multiplier: value.backoff_multiplier,
                max_interval_ms: value.max_interval_ms,
                limit: value.limit,
                on_limit: value.on_limit,
                jitter: value.jitter,
            }
        }
    }

    impl From<RepeatPolicyWire> for RepeatPolicy {
        fn from(value: RepeatPolicyWire) -> Self {
            Self {
                mode: value.mode,
                condition: value.condition,
                interval_ms: value.interval_ms,
                backoff_multiplier: value.backoff_multiplier,
                max_interval_ms: value.max_interval_ms,
                limit: value.limit,
                on_limit: value.on_limit,
                jitter: value.jitter,
            }
        }
    }

    #[derive(Deserialize, Serialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct SimulationConfigWire {
        force_failure: bool,
        #[serde(default)]
        failure_message: Option<String>,
        #[serde(default)]
        latency_ms: Option<u64>,
    }

    impl From<&SimulationConfig> for SimulationConfigWire {
        fn from(value: &SimulationConfig) -> Self {
            Self {
                force_failure: value.force_failure,
                failure_message: value.failure_message.clone(),
                latency_ms: value.latency_ms,
            }
        }
    }

    impl From<SimulationConfigWire> for SimulationConfig {
        fn from(value: SimulationConfigWire) -> Self {
            Self {
                force_failure: value.force_failure,
                failure_message: value.failure_message,
                latency_ms: value.latency_ms,
            }
        }
    }

    macro_rules! option_codec {
        ($module:ident, $type:ident, $wire:ident) => {
            pub(super) mod $module {
                use super::$type;
                use super::$wire;
                use serde::{Deserialize, Deserializer, Serialize, Serializer};

                pub fn serialize<S>(value: &Option<$type>, serializer: S) -> Result<S::Ok, S::Error>
                where
                    S: Serializer,
                {
                    value.as_ref().map(<$wire>::from).serialize(serializer)
                }

                pub fn deserialize<'de, D>(deserializer: D) -> Result<Option<$type>, D::Error>
                where
                    D: Deserializer<'de>,
                {
                    Option::<$wire>::deserialize(deserializer).map(|value| value.map(Into::into))
                }
            }
        };
    }

    option_codec!(retry, RetryPolicy, RetryPolicyWire);
    pub(super) mod retry_profiles {
        use super::{RetryPolicy, RetryPolicyWire};
        use serde::{Deserialize, Deserializer, Serialize, Serializer};

        use std::collections::BTreeMap;

        pub fn serialize<S>(
            value: &BTreeMap<String, RetryPolicy>,
            serializer: S,
        ) -> Result<S::Ok, S::Error>
        where
            S: Serializer,
        {
            value
                .iter()
                .map(|(name, policy)| (name, RetryPolicyWire::from(policy)))
                .collect::<BTreeMap<_, _>>()
                .serialize(serializer)
        }

        pub fn deserialize<'de, D>(
            deserializer: D,
        ) -> Result<BTreeMap<String, RetryPolicy>, D::Error>
        where
            D: Deserializer<'de>,
        {
            BTreeMap::<String, RetryPolicyWire>::deserialize(deserializer).map(|profiles| {
                profiles
                    .into_iter()
                    .map(|(name, policy)| (name, policy.into()))
                    .collect()
            })
        }
    }
    option_codec!(cache, CachePolicy, CachePolicyWire);
    option_codec!(
        circuit_breaker,
        CircuitBreakerPolicy,
        CircuitBreakerPolicyWire
    );
    option_codec!(repeat, RepeatPolicy, RepeatPolicyWire);
    option_codec!(simulation, SimulationConfig, SimulationConfigWire);
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthoringDiagnostic {
    pub code: String,
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actual: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reference: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub severity: Option<AuthoringDiagnosticSeverity>,
}

impl AuthoringDiagnostic {
    pub(super) fn new(code: impl Into<String>, path: impl Into<String>) -> Self {
        let code = code.into();
        Self {
            expected: Self::suggestion(&code).map(str::to_owned),
            code,
            path: path.into(),
            subject: None,
            actual: None,
            reference: None,
            severity: None,
        }
    }
}

impl AuthoringWorkflow {
    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: fragment node is serializable; fragment edge is serializable."
    )]
    pub fn expand_fragments(&self) -> Result<Self, Vec<AuthoringDiagnostic>> {
        if self.fragments.is_empty() {
            return Ok(self.clone());
        }

        let mut expanded = self.clone();
        expanded.fragments.clear();
        expanded.nodes.clear();
        expanded.edges.clone_from(&self.edges);
        let mut diagnostics = Vec::new();

        for (index, node) in self.nodes.iter().enumerate() {
            let Some(fragment_name) = node.fragment.as_deref() else {
                expanded.nodes.push(node.clone());
                continue;
            };
            let Some(fragment) = self.fragments.get(fragment_name) else {
                diagnostics.push(AuthoringDiagnostic::new(
                    "unknown_fragment",
                    format!("nodes[{index}].fragment"),
                ));
                continue;
            };
            if node.operation != "core.fragment" {
                diagnostics.push(AuthoringDiagnostic::new(
                    "fragment_operation_conflict",
                    format!("nodes[{index}].operation"),
                ));
                continue;
            }
            let with = Value::Object(node.with.clone().into_iter().collect());
            let schema = fragment
                .params_schema
                .as_object()
                .cloned()
                .unwrap_or_default();
            let validator = match SchemaValidator::compile(&schema, SchemaLimits::default()) {
                Ok(validator) => validator,
                Err(_) => {
                    diagnostics.push(AuthoringDiagnostic::new(
                        "fragment_input_invalid",
                        format!("fragments.{fragment_name}.paramsSchema"),
                    ));
                    continue;
                }
            };
            let canonical_with = match validator.coerce_and_validate(&with) {
                Ok(value) => value,
                Err(violation) => {
                    diagnostics.push(AuthoringDiagnostic::new(
                        "fragment_input_invalid",
                        format!("nodes[{index}].with{}", violation.pointer),
                    ));
                    continue;
                }
            };
            let Some(with) = canonical_with.as_object() else {
                diagnostics.push(AuthoringDiagnostic::new(
                    "fragment_input_invalid",
                    format!("nodes[{index}].with"),
                ));
                continue;
            };
            let prefix = node.id.clone();
            let local_ids = fragment
                .nodes
                .iter()
                .map(|item| item.id.as_str())
                .collect::<BTreeSet<_>>();

            for (fragment_index, fragment_node) in fragment.nodes.iter().enumerate() {
                if fragment_node.fragment.is_some() {
                    diagnostics.push(AuthoringDiagnostic::new(
                        "nested_fragment",
                        format!("fragments.{fragment_name}.nodes[{fragment_index}].fragment"),
                    ));
                    continue;
                }
                let value =
                    serde_json::to_value(fragment_node).expect("fragment node is serializable");
                let substituted = substitute_with(&value, with);
                let mut expanded_node: AuthoringNode = match serde_json::from_value(substituted) {
                    Ok(node) => node,
                    Err(_) => {
                        diagnostics.push(AuthoringDiagnostic::new(
                            "fragment_expansion_failed",
                            format!("fragments.{fragment_name}.nodes[{fragment_index}]"),
                        ));
                        continue;
                    }
                };
                expanded_node.id = format!("{prefix}${}", fragment_node.id);
                expanded.nodes.push(expanded_node);
            }

            for fragment_edge in &fragment.edges {
                let value =
                    serde_json::to_value(fragment_edge).expect("fragment edge is serializable");
                let substituted = substitute_with(&value, with);
                let mut expanded_edge: Edge = match serde_json::from_value(substituted) {
                    Ok(edge) => edge,
                    Err(_) => {
                        diagnostics.push(AuthoringDiagnostic::new(
                            "fragment_expansion_failed",
                            format!("fragments.{fragment_name}.edges"),
                        ));
                        continue;
                    }
                };
                expanded_edge.from =
                    prefix_fragment_endpoint(expanded_edge.from, &local_ids, &prefix);
                expanded_edge.to = prefix_fragment_endpoint(expanded_edge.to, &local_ids, &prefix);
                expanded.edges.push(expanded_edge);
            }
        }

        if diagnostics.is_empty() {
            Ok(expanded)
        } else {
            Err(diagnostics)
        }
    }

    pub fn parse(bytes: &[u8], limits: ResourceLimits) -> Result<Self, Vec<AuthoringDiagnostic>> {
        if bytes.len() > limits.max_document_bytes {
            return Err(vec![Self::limit_diagnostic(
                "document_too_large",
                &LimitViolation::new("document_too_large", bytes.len(), limits.max_document_bytes),
            )]);
        }
        if let Ok(value) = serde_json::from_slice::<Value>(bytes)
            && let Some(nodes) = value.get("nodes").and_then(Value::as_array)
        {
            for (index, node) in nodes.iter().enumerate() {
                if node
                    .as_object()
                    .is_some_and(|object| object.contains_key("triggers"))
                {
                    return Err(vec![AuthoringDiagnostic::new(
                        "triggers_removed",
                        format!("nodes[{index}].triggers"),
                    )]);
                }
            }
        }
        let value: Value = match serde_json::from_slice(bytes) {
            Ok(value) => value,
            Err(error) => {
                let mut diagnostic = AuthoringDiagnostic::new("invalid_json", "$");
                diagnostic.reference = Some(error.to_string());
                return Err(vec![diagnostic]);
            }
        };
        if Self::json_depth(&value) > limits.max_json_depth {
            return Err(vec![Self::limit_diagnostic(
                "document_too_deep",
                &LimitViolation::new(
                    "document_too_deep",
                    Self::json_depth(&value),
                    limits.max_json_depth,
                ),
            )]);
        }
        Self::deserialize(&value).map_err(|error| {
            let mut diagnostic =
                AuthoringDiagnostic::new("invalid_document", Self::undecodable_path(&value));
            diagnostic.reference = Some(error.to_string());
            vec![diagnostic]
        })
    }

    /// Points at the node or edge that does not decode, or at the document when both lists do.
    fn undecodable_path(document: &Value) -> String {
        let items = |list: &str| document.get(list).and_then(Value::as_array);
        let node = items("nodes")
            .and_then(|nodes| {
                nodes
                    .iter()
                    .position(|node| AuthoringNode::deserialize(node).is_err())
            })
            .map(|index| format!("nodes[{index}]"));
        let edge = || {
            items("edges")
                .and_then(|edges| {
                    edges
                        .iter()
                        .position(|edge| Edge::deserialize(edge).is_err())
                })
                .map(|index| format!("edges[{index}]"))
        };
        node.or_else(edge).unwrap_or_else(|| "$".to_owned())
    }

    /// Serializes the authoring model with recursively ordered object keys.
    ///
    /// Arrays retain their author-defined order. This is the canonical byte
    /// sequence used by [`AuthoringWorkflow::digest`].
    ///
    /// # Panics
    ///
    /// Panics if one of the model's serde implementations cannot produce a
    /// JSON value. All current authoring fields are JSON-serializable values.
    ///
    /// # Examples
    ///
    /// ```
    /// use flektor_core::application::semantic::{AuthoringWorkflow, ResourceLimits};
    ///
    /// let workflow = AuthoringWorkflow::parse(
    ///     br#"{"apiVersion":"1.0.0","workflow":{"id":"x","entry":["n"]},"nodes":[{"id":"n","operation":"core.mapping","input":{}}]}"#,
    ///     ResourceLimits::default(),
    /// ).unwrap();
    /// assert!(!workflow.canonical_bytes().is_empty());
    /// ```
    #[expect(
        clippy::expect_used,
        reason = "CodeWorkflowArtifact contains internally constructed fields that implement serialization."
    )]
    pub fn canonical_bytes(&self) -> Vec<u8> {
        let value = serde_json::to_value(self).expect("authoring workflow is serializable");
        serde_json::to_vec(&Self::canonical_json(value))
            .expect("canonical authoring workflow is serializable")
    }

    /// Computes the versioned SHA-256 digest of the canonical authoring bytes.
    ///
    /// The [`AuthoringWorkflow::canonical_bytes`] preimage is prefixed with
    /// the `flektor.authoring.v1` domain separator before hashing.
    ///
    /// # Panics
    ///
    /// Has the same serialization panic conditions as
    /// [`AuthoringWorkflow::canonical_bytes`].
    ///
    /// # Examples
    ///
    /// ```
    /// use flektor_core::application::semantic::{AuthoringWorkflow, ResourceLimits};
    ///
    /// let workflow = AuthoringWorkflow::parse(
    ///     br#"{"apiVersion":"1.0.0","workflow":{"id":"x","entry":["n"]},"nodes":[{"id":"n","operation":"core.mapping","input":{}}]}"#,
    ///     ResourceLimits::default(),
    /// ).unwrap();
    /// assert!(workflow.digest().starts_with("sha256:"));
    /// ```
    pub fn digest(&self) -> String {
        let mut digest = Sha256::new();
        // Keep the schema namespace in the preimage so a future authoring
        // version cannot accidentally share a digest with this wire format.
        digest.update(b"flektor.authoring.v1\0");
        digest.update(self.canonical_bytes());
        format!("sha256:{}", hex::encode(digest.finalize()))
    }

    pub fn merge_resolved_includes(
        &mut self,
        resolved: &BTreeMap<String, AuthoringWorkflow>,
    ) -> Vec<AuthoringDiagnostic> {
        let mut diagnostics = Vec::new();
        let includes = MemTake(&mut self.includes);
        let mut included_const_names = BTreeSet::new();
        let mut included_profile_names = BTreeSet::new();
        let mut included_sensitive_names = BTreeSet::new();
        for (include_index, include) in includes.iter().enumerate() {
            let Some(source) = resolved.get(&include.reference) else {
                diagnostics.push(AuthoringDiagnostic::new(
                    "unknown_include",
                    format!("includes[{include_index}].ref"),
                ));
                continue;
            };
            for section in &include.bring {
                match section {
                    IncludeSection::Consts => {
                        for entry in source.consts.as_deref().unwrap_or_default() {
                            for (name, value) in entry {
                                let exists_locally = self.consts.as_ref().is_some_and(|entries| {
                                    entries.iter().any(|item| item.contains_key(name))
                                });
                                if exists_locally || !included_const_names.insert(name.clone()) {
                                    diagnostics.push(AuthoringDiagnostic::new(
                                        "duplicate_included_const",
                                        format!("includes[{include_index}].consts.{name}"),
                                    ));
                                } else {
                                    self.consts
                                        .get_or_insert_with(Vec::new)
                                        .push(BTreeMap::from([(name.clone(), value.clone())]));
                                }
                            }
                        }
                    }
                    IncludeSection::RetryProfiles => {
                        for (name, policy) in &source.retry_profiles {
                            if self.retry_profiles.contains_key(name)
                                || !included_profile_names.insert(name.clone())
                            {
                                diagnostics.push(AuthoringDiagnostic::new(
                                    "duplicate_included_retry_profile",
                                    format!("includes[{include_index}].retryProfiles.{name}"),
                                ));
                            } else {
                                self.retry_profiles.insert(name.clone(), policy.clone());
                            }
                        }
                    }
                    IncludeSection::SensitiveData => {
                        for name in &source.workflow.sensitive_data.clone().unwrap_or_default() {
                            if !included_sensitive_names.insert(name.clone()) {
                                diagnostics.push(AuthoringDiagnostic::new(
                                    "duplicate_included_sensitive_data",
                                    format!("includes[{include_index}].sensitiveData.{name}"),
                                ));
                            } else {
                                self.workflow
                                    .sensitive_data
                                    .get_or_insert_with(Vec::new)
                                    .push(name.clone());
                            }
                        }
                    }
                }
            }
        }
        diagnostics
    }
}

#[cfg(test)]
mod tests {
    use serde::Deserialize;
    use serde_json::{Value, json};

    use super::super::from_authoring::AuthoringConverter;
    use crate::domain::context::InvocationTarget;
    use crate::domain::node::CancelOn;
    use crate::domain::utils::Version;
    use crate::domain::workflow::{
        BatchControl, Endpoint, InvocationTrigger, MessageHandlerDefinition, NullComparisonMode,
        TriggerSource, ValueExpression,
    };
    use crate::semantic::authoring::{
        AUTHORING_API_VERSION, AuthoringDiagnosticSeverity, AuthoringFragment, AuthoringNode,
        AuthoringWorkflow, DocumentInclude, Edge, GUARDRAIL_RULE_SET, IncludeSection,
        LimitViolation, ResourceLimits, SUPPORTED_AUTHORING_API_RANGE, WorkflowMetadata,
        is_supported_authoring_api_version,
    };
    use std::collections::{BTreeMap, BTreeSet};

    #[test]
    fn supported_authoring_api_accepts_the_full_1_0_patch_series() {
        assert!(is_supported_authoring_api_version("1.0.0"));
        assert!(is_supported_authoring_api_version("1.0.42"));
        assert!(!is_supported_authoring_api_version("0.9.9"));
        assert!(!is_supported_authoring_api_version("1.1.0"));
        assert!(!is_supported_authoring_api_version("1.0.invalid"));
        assert_eq!(SUPPORTED_AUTHORING_API_RANGE, "1.0.x");
    }

    #[test]
    fn guardrail_configuration_requires_a_known_rule_set_and_advisory_allow_codes() {
        let unknown = AuthoringWorkflow::parse(
            br#"{"apiVersion":"1.0.0","workflow":{"id":"x","entry":["n"],"guardrails":{"ruleSet":"decision-strict/v2"}},"nodes":[{"id":"n","operation":"core.mapping","input":{}}]}"#,
            ResourceLimits::default(),
        )
        .expect("guardrail configuration is structurally valid");

        let unknown_codes = unknown
            .validate_guardrails()
            .into_iter()
            .map(|diagnostic| diagnostic.code)
            .collect::<Vec<_>>();
        assert_eq!(unknown_codes, ["unknown_guardrail_rule_set"]);

        let invalid_allow = AuthoringWorkflow::parse(
            br#"{"apiVersion":"1.0.0","workflow":{"id":"x","entry":["n"],"guardrails":{"ruleSet":"decision-strict/v1","allow":["literal_credential"]}},"nodes":[{"id":"n","operation":"core.mapping","input":{}}]}"#,
            ResourceLimits::default(),
        )
        .expect("guardrail configuration is structurally valid");
        let diagnostic = invalid_allow
            .validate_guardrails()
            .pop()
            .expect("non-advisory allow is rejected");
        assert_eq!(diagnostic.code, "guardrail_allow_requires_advisory");
        assert_eq!(
            diagnostic.severity,
            Some(AuthoringDiagnosticSeverity::Error)
        );
    }

    #[test]
    fn optional_guardrail_fields_preserve_default_authoring_bytes() {
        let plain = AuthoringWorkflow::parse(
            br#"{"apiVersion":"1.0.0","workflow":{"id":"x","entry":["n"]},"nodes":[{"id":"n","operation":"core.mapping","input":{}}]}"#,
            ResourceLimits::default(),
        )
        .expect("plain workflow parses");
        let guarded = AuthoringWorkflow::parse(
            br#"{"apiVersion":"1.0.0","workflow":{"id":"x","entry":["n"],"guardrails":{"ruleSet":"decision-strict/v1"}},"nodes":[{"id":"n","operation":"core.mapping","input":{}}]}"#,
            ResourceLimits::default(),
        )
        .expect("guarded workflow parses");
        let strict = AuthoringWorkflow::parse(
            br#"{"apiVersion":"1.0.0","workflow":{"id":"x","entry":["n"],"nullComparisonMode":"strict"},"nodes":[{"id":"n","operation":"core.mapping","input":{}}]}"#,
            ResourceLimits::default(),
        )
        .expect("strict mode parses");

        assert!(
            !String::from_utf8(plain.canonical_bytes())
                .expect("canonical authoring bytes are UTF-8")
                .contains("guardrails")
        );
        assert!(
            !String::from_utf8(plain.canonical_bytes())
                .expect("canonical authoring bytes are UTF-8")
                .contains("nullComparisonMode")
        );
        assert_ne!(plain.digest(), guarded.digest());
        assert_ne!(plain.digest(), strict.digest());
        let converted = AuthoringConverter::convert(&strict).expect("strict mode converts");
        assert_eq!(
            converted.workflow.null_comparison_mode,
            Some(NullComparisonMode::Strict)
        );
        assert_eq!(GUARDRAIL_RULE_SET, "decision-strict/v1");
    }

    #[test]
    fn semantic_validation_accepts_an_authoring_patch_version() {
        let document = AuthoringWorkflow::parse(
            br#"{"apiVersion":"1.0.42","workflow":{"id":"x","entry":["n"]},"nodes":[{"id":"n","operation":"core.mapping","input":{}}]}"#,
            ResourceLimits::default(),
        )
        .expect("structurally valid authoring document");

        let diagnostics = document.validate(ResourceLimits::default());

        assert!(
            diagnostics
                .iter()
                .all(|diagnostic| diagnostic.code != "unsupported_api_version"),
            "{diagnostics:?}"
        );
    }

    #[test]
    fn error_filters_are_limited_to_failed_edges_and_allow_one_default_route() {
        let valid = AuthoringWorkflow::parse(
            br#"{
              "apiVersion":"1.0.0",
              "workflow":{"id":"routes","entry":["charge"]},
              "nodes":[
                {"id":"charge","operation":"core.mapping","input":{}},
                {"id":"retry","operation":"core.mapping","input":{}},
                {"id":"reject","operation":"core.mapping","input":{}}
              ],
              "edges":[
                {"from":"charge","to":"retry","on":"failed","error":{"errorCodes":["NODE_TIMEOUT"]}},
                {"from":"charge","to":"reject","on":"failed"}
              ]
            }"#,
            ResourceLimits::default(),
        )
        .expect("valid filtered failure route parses");
        let valid_diagnostics = valid.validate(ResourceLimits::default());
        assert!(
            !valid_diagnostics.iter().any(|diagnostic| {
                matches!(
                    diagnostic.code.as_str(),
                    "invalid_error_filter" | "duplicate_failure_edge_default"
                )
            }),
            "{valid_diagnostics:?}"
        );

        let invalid = AuthoringWorkflow::parse(
            br#"{
              "apiVersion":"1.0.0",
              "workflow":{"id":"routes","entry":["charge"]},
              "nodes":[
                {"id":"charge","operation":"core.mapping","input":{}},
                {"id":"retry","operation":"core.mapping","input":{}}
              ],
              "edges":[
                {"from":"charge","to":"retry","on":"succeeded","error":{"errorCodes":["NODE_TIMEOUT"]}}
              ]
            }"#,
            ResourceLimits::default(),
        )
        .expect("misplaced filter is structurally valid");
        let invalid_diagnostics = invalid.validate(ResourceLimits::default());
        assert!(
            invalid_diagnostics
                .iter()
                .any(|diagnostic| { diagnostic.code == "error_filter_on_non_failure_edge" }),
            "{invalid_diagnostics:?}"
        );
    }

    #[test]
    fn shared_authoring_parity_fixture_accepts_a_patch_api_version() {
        let document = AuthoringWorkflow::parse(
            include_str!("../../../resources/fixtures/authoring-parity.json").as_bytes(),
            ResourceLimits::default(),
        )
        .expect("shared parity fixture is structurally valid");

        assert_eq!(document.api_version, "1.0.42");
        assert!(is_supported_authoring_api_version(&document.api_version));
    }

    #[derive(Debug, Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct StructuralFixtureCorpus {
        documents: Vec<StructuralFixture>,
    }

    #[derive(Debug, Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct StructuralFixture {
        name: String,
        structurally_valid: bool,
        #[serde(default)]
        semantic_codes: Vec<String>,
        document: Value,
    }

    #[test]
    fn digest_uses_canonical_object_order() {
        // Arrange
        let first = AuthoringWorkflow {
            api_version: AUTHORING_API_VERSION.into(),
            workflow: WorkflowMetadata {
                id: "example".into(),
                entry: vec!["start".into()],
                ..Default::default()
            },
            event_catalog: None,
            nodes: vec![AuthoringNode {
                id: "start".into(),
                operation: "core.mapping".into(),
                input: serde_json::from_str(r#"{"z":1,"a":{"y":2,"x":3}}"#).expect("json"),
                ..Default::default()
            }],
            consts: None,
            lets: Vec::new(),
            includes: Vec::new(),
            fragments: BTreeMap::new(),
            tools: BTreeMap::new(),
            functions: Vec::new(),
            defers: Vec::new(),
            handlers: Vec::new(),
            retry_profiles: BTreeMap::new(),
            edges: Vec::new(),
            edges_exhaustive: None,
        };
        let second = AuthoringWorkflow {
            nodes: vec![AuthoringNode {
                input: json!({"a": {"x": 3, "y": 2}, "z": 1}),
                ..first.nodes[0].clone()
            }],
            ..first.clone()
        };

        let mut different = first.clone();
        different.nodes[0].input = json!({"a": {"x": 3, "y": 4}, "z": 1});
        let mut operation_alias = first.clone();
        operation_alias.nodes[0].operation = "mapping".into();

        // Act
        let first_digest = first.digest();
        let second_digest = second.digest();
        let different_digest = different.digest();
        let operation_alias_digest = operation_alias.digest();

        // Assert
        assert_eq!(first_digest, second_digest);
        assert_ne!(different_digest, second_digest);
        assert_ne!(operation_alias_digest, first_digest);
    }

    #[test]
    fn message_handlers_participate_in_the_authoring_digest() {
        let mut document = AuthoringWorkflow {
            api_version: AUTHORING_API_VERSION.into(),
            workflow: WorkflowMetadata {
                id: "example".into(),
                entry: vec!["start".into()],
                ..Default::default()
            },
            nodes: vec![AuthoringNode {
                id: "start".into(),
                operation: "core.mapping".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let empty_digest = document.digest();
        document.handlers.push(MessageHandlerDefinition::Query {
            name: "status".into(),
            result: ValueExpression::Path("$.snapshot.variables.status".into()),
        });

        assert_ne!(document.digest(), empty_digest);
    }

    #[test]
    fn message_handler_validation_rejects_duplicate_names_and_unknown_signal_nodes() {
        let document = AuthoringWorkflow {
            api_version: AUTHORING_API_VERSION.into(),
            workflow: WorkflowMetadata {
                id: "example".into(),
                entry: vec!["start".into()],
                ..Default::default()
            },
            nodes: vec![AuthoringNode {
                id: "start".into(),
                operation: "core.mapping".into(),
                ..Default::default()
            }],
            handlers: vec![
                MessageHandlerDefinition::Signal {
                    name: "refresh".into(),
                    node: "missing".into(),
                    payload: ValueExpression::Path("$.payload".into()),
                },
                MessageHandlerDefinition::Query {
                    name: "refresh".into(),
                    result: ValueExpression::Path("$.payload".into()),
                },
            ],
            ..Default::default()
        };

        let codes = document
            .validate(ResourceLimits::default())
            .into_iter()
            .map(|diagnostic| diagnostic.code)
            .collect::<BTreeSet<_>>();

        assert!(codes.contains("duplicate_message_handler"));
        assert!(codes.contains("invalid_signal_handler_node"));
    }

    #[test]
    fn minimal_emission_keeps_the_corpus_shape() {
        // Arrange
        let document = AuthoringWorkflow {
            api_version: AUTHORING_API_VERSION.into(),
            workflow: WorkflowMetadata {
                id: "reserva".into(),
                entry: vec!["validar".into()],
                ..Default::default()
            },
            event_catalog: None,
            consts: None,
            lets: Vec::new(),
            includes: Vec::new(),
            fragments: BTreeMap::new(),
            tools: BTreeMap::new(),
            functions: Vec::new(),
            defers: Vec::new(),
            handlers: Vec::new(),
            retry_profiles: BTreeMap::new(),
            edges: Vec::new(),
            edges_exhaustive: None,
            nodes: vec![AuthoringNode {
                id: "validar".into(),
                operation: "core.mapping".into(),
                input: json!({"b": 2, "a": 1}),
                ..Default::default()
            }],
        };
        // Act
        let parsed = AuthoringWorkflow::parse(
            &serde_json::to_vec(&document).expect("json"),
            ResourceLimits::default(),
        )
        .expect("parse");
        // Assert
        assert_eq!(parsed, document);
        assert!(parsed.validate(ResourceLimits::default()).is_empty());
    }

    #[test]
    fn optional_fields_are_omitted_when_absent() {
        // Arrange
        let document = AuthoringWorkflow {
            api_version: AUTHORING_API_VERSION.into(),
            workflow: WorkflowMetadata {
                id: "reserva".into(),
                entry: vec!["cargar".into()],
                ..Default::default()
            },
            event_catalog: None,
            consts: Some(vec![BTreeMap::from([(
                "BASE_URL".into(),
                json!("https://api.ejemplo.com"),
            )])]),
            lets: Vec::new(),
            includes: Vec::new(),
            fragments: BTreeMap::new(),
            tools: BTreeMap::new(),
            functions: Vec::new(),
            defers: Vec::new(),
            handlers: Vec::new(),
            retry_profiles: BTreeMap::new(),
            edges: Vec::new(),
            edges_exhaustive: None,
            nodes: vec![AuthoringNode {
                id: "cargar".into(),
                operation: "core.mapping".into(),
                input: json!({"base": "@consts.BASE_URL"}),
                timeout: Some(30_000),
                ..Default::default()
            }],
        };
        // Act
        let value: Value = serde_json::to_value(&document).expect("json");
        // Assert
        assert_eq!(value["nodes"][0]["timeout"], json!(30_000));
        assert!(value["nodes"][0].get("retries").is_none());
        assert_eq!(
            value["consts"],
            json!([{"BASE_URL": "https://api.ejemplo.com"}])
        );
        assert!(value["workflow"].get("name").is_none());
    }

    #[test]
    fn fragment_expansion_prefixes_local_nodes_and_merges_edges() {
        // Arrange
        let document = AuthoringWorkflow {
            api_version: AUTHORING_API_VERSION.into(),
            workflow: WorkflowMetadata {
                id: "workflow".into(),
                entry: vec!["call$request".into()],
                ..Default::default()
            },
            nodes: vec![
                AuthoringNode {
                    id: "call".into(),
                    operation: "core.fragment".into(),
                    fragment: Some("httpEnvelopeCall".into()),
                    with: BTreeMap::from([("target".into(), json!("sink"))]),
                    ..Default::default()
                },
                AuthoringNode {
                    id: "sink".into(),
                    operation: "core.mapping".into(),
                    ..Default::default()
                },
            ],
            fragments: BTreeMap::from([(
                "httpEnvelopeCall".into(),
                AuthoringFragment {
                    params_schema: json!({
                        "type": "object",
                        "required": ["target"],
                        "properties": {"target": {"type": "string"}}
                    }),
                    nodes: vec![AuthoringNode {
                        id: "request".into(),
                        operation: "core.mapping".into(),
                        input: json!({"target": "@with.target"}),
                        ..Default::default()
                    }],
                    edges: vec![Edge {
                        from: Endpoint::node("request"),
                        to: Endpoint::node("@with.target"),
                        on: None,
                        when: None,
                        error: None,
                    }],
                },
            )]),
            ..Default::default()
        };

        // Act
        let expanded = document.expand_fragments().expect("fragment expands");

        // Assert
        assert!(expanded.fragments.is_empty());
        assert_eq!(expanded.nodes[0].id, "call$request");
        assert_eq!(expanded.nodes[0].input["target"], "sink");
        assert_eq!(expanded.edges[0].from, Endpoint::node("call$request"));
        assert_eq!(expanded.edges[0].to, Endpoint::node("sink"));
        assert_eq!(expanded.workflow.entry, vec!["call$request"]);
    }

    #[test]
    fn authoring_parser_and_edge_validation_report_limits_and_bad_shapes() {
        // Arrange
        let invalid_json =
            AuthoringWorkflow::parse(b"{", ResourceLimits::default()).expect_err("invalid json");
        let shallow_limits = ResourceLimits {
            max_json_depth: 1,
            ..ResourceLimits::default()
        };
        let deep_json = AuthoringWorkflow::parse(br#"{"workflow":{"id":"x"}}"#, shallow_limits);
        let mut diagnostics = Vec::new();
        AuthoringWorkflow::validate_edges(
            &[Edge {
                from: Endpoint::node("missing"),
                to: Endpoint::node("node"),
                on: None,
                when: None,
                error: None,
            }],
            &BTreeSet::from(["node".to_string()]),
            None,
            &[AuthoringNode {
                id: "node".into(),
                ..Default::default()
            }],
            ResourceLimits::default().max_edges,
            &mut diagnostics,
        );
        let diagnostic = AuthoringWorkflow::limit_diagnostic(
            "document_too_deep",
            &LimitViolation::new("document_too_deep", 3, 2),
        );
        // Act
        let depths = [
            AuthoringWorkflow::json_depth(&Value::Null),
            AuthoringWorkflow::json_depth(&json!([{"nested": true}])),
        ];

        // Assert
        assert_eq!(invalid_json[0].code, "invalid_json");
        assert!(
            invalid_json[0]
                .expected
                .as_deref()
                .is_some_and(|suggestion| suggestion.contains("valid JSON"))
        );
        assert_eq!(
            deep_json.expect_err("depth limit")[0].code,
            "document_too_deep"
        );
        assert!(
            diagnostics
                .iter()
                .any(|item| item.code == "unknown_edge_endpoint")
        );
        assert!(
            diagnostic
                .expected
                .as_deref()
                .is_some_and(|suggestion| suggestion.contains("depth limit"))
        );
        assert_eq!(diagnostic.actual.as_deref(), Some("3"));
        assert_eq!(
            diagnostic.reference.as_deref(),
            Some("Maximum supported value: 2.")
        );
        assert_eq!(depths, [1, 3]);
    }

    #[test]
    fn ordered_lets_reject_forward_and_unknown_references() {
        let document = AuthoringWorkflow {
            workflow: WorkflowMetadata {
                id: "lets".into(),
                entry: vec!["start".into()],
                ..Default::default()
            },
            lets: vec![
                BTreeMap::from([("first".into(), json!("@let.second"))]),
                BTreeMap::from([("second".into(), json!("@event.value"))]),
                BTreeMap::from([("third".into(), json!("@let.missing"))]),
            ],
            nodes: vec![AuthoringNode {
                id: "start".into(),
                ..Default::default()
            }],
            ..Default::default()
        };

        let codes = document
            .validate(ResourceLimits::default())
            .into_iter()
            .map(|diagnostic| diagnostic.code)
            .collect::<Vec<_>>();

        assert!(codes.iter().any(|code| code == "let_forward_reference"));
        assert!(codes.iter().any(|code| code == "unknown_let"));
    }

    #[test]
    fn resolved_includes_merge_selected_sections_and_reject_duplicate_consts() {
        let shared = AuthoringWorkflow {
            workflow: WorkflowMetadata {
                id: "shared".into(),
                entry: vec!["start".into()],
                sensitive_data: Some(vec!["token".into()]),
                ..Default::default()
            },
            consts: Some(vec![BTreeMap::from([(
                "URL".into(),
                json!("https://example.test"),
            )])]),
            ..Default::default()
        };
        let mut phase = AuthoringWorkflow {
            workflow: WorkflowMetadata {
                id: "phase".into(),
                entry: vec!["start".into()],
                ..Default::default()
            },
            includes: vec![DocumentInclude {
                reference: "pkg:shared@1.0.0".into(),
                bring: vec![IncludeSection::Consts, IncludeSection::SensitiveData],
            }],
            nodes: vec![AuthoringNode {
                id: "start".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let resolved = BTreeMap::from([(String::from("pkg:shared@1.0.0"), shared)]);

        let diagnostics = phase.merge_resolved_includes(&resolved);

        assert!(diagnostics.is_empty());
        assert_eq!(
            phase.consts.as_ref().unwrap()[0]["URL"],
            "https://example.test"
        );
        assert_eq!(
            phase.workflow.sensitive_data.as_deref(),
            Some(["token".to_string()].as_slice())
        );

        phase.consts.as_mut().unwrap().push(BTreeMap::from([(
            "URL".into(),
            json!("https://local.example"),
        )]));
        phase.includes = vec![DocumentInclude {
            reference: "pkg:shared@1.0.0".into(),
            bring: vec![IncludeSection::Consts],
        }];
        let duplicate = phase.merge_resolved_includes(&resolved);
        assert!(
            duplicate
                .iter()
                .any(|diagnostic| diagnostic.code == "duplicate_included_const")
        );
    }

    #[test]
    fn shared_structural_fixtures_match_serde_and_semantic_expectations() {
        // Arrange
        let corpus: StructuralFixtureCorpus = serde_json::from_str(include_str!(
            "../../../resources/fixtures/authoring-structural.json"
        ))
        .expect("authoring structural fixtures");

        // Act
        let results = corpus.documents.into_iter().map(|fixture| {
            let bytes = serde_json::to_vec(&fixture.document).expect("fixture json");
            let parsed = AuthoringWorkflow::parse(&bytes, ResourceLimits::default());
            (fixture, parsed)
        });

        // Assert
        for (fixture, parsed) in results {
            if fixture.structurally_valid {
                let document = parsed.unwrap_or_else(|error| {
                    panic!("fixture {} should parse: {error:?}", fixture.name)
                });
                let codes: Vec<String> = document
                    .validate(ResourceLimits::default())
                    .into_iter()
                    .map(|diagnostic| diagnostic.code)
                    .collect();
                for expected in fixture.semantic_codes {
                    assert!(
                        codes.iter().any(|actual| actual == &expected),
                        "fixture {} is missing semantic diagnostic {expected}: {codes:?}",
                        fixture.name
                    );
                }
            } else {
                assert!(
                    parsed.is_err(),
                    "fixture {} should fail structural parsing",
                    fixture.name
                );
            }
        }
    }

    #[test]
    fn version_1_0_batch_triggers_validate_and_preserve_the_document_version() {
        // Arrange
        let document = AuthoringWorkflow {
            api_version: "1.0.0".into(),
            workflow: WorkflowMetadata {
                id: "batched-orders".into(),
                entry: vec!["start".into()],
                invocation_triggers: vec![InvocationTrigger {
                    id: "orders".into(),
                    source: TriggerSource::Event {
                        name: "order.created".into(),
                        predicate: None,
                    },
                    target: InvocationTarget::default(),
                    key: None,
                    input: ValueExpression::Path("$.payload".into()),
                    idempotency: ValueExpression::Path("$.request_id".into()),
                    cancel_on: None,
                    cancel_previous: None,
                    flow_control: None,
                    batch: Some(BatchControl {
                        max_size: 10,
                        timeout_ms: 5_000,
                        key: None,
                        predicate: None,
                    }),
                }],
                ..Default::default()
            },
            event_catalog: Some(
                serde_json::from_value(json!({
                    "revision": "1",
                    "events": {
                        "order.created": {
                            "name": "order.created",
                            "schema": {"type": "object"}
                        }
                    }
                }))
                .expect("event catalog"),
            ),
            nodes: vec![AuthoringNode {
                id: "start".into(),
                operation: "core.mapping".into(),
                ..Default::default()
            }],
            ..Default::default()
        };

        // Act
        let diagnostics = document.validate(ResourceLimits::default());
        let converted = AuthoringConverter::convert(&document).expect("authoring conversion");

        // Assert
        assert!(diagnostics.is_empty(), "{diagnostics:?}");
        assert_eq!(converted.api_version, Version::new(1, 0, 0));
    }

    #[test]
    fn pinned_tools_are_structural_inputs_and_malformed_pins_fail_parsing() {
        let valid = serde_json::json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "tools", "entry": ["start"]},
            "tools": {
                "jq": "jq@1.7.1#sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
            },
            "nodes": [{"id": "start", "operation": "core.mapping"}]
        });
        let invalid = serde_json::json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "tools", "entry": ["start"]},
            "tools": {"jq": "jq@latest"},
            "nodes": [{"id": "start", "operation": "core.mapping"}]
        });

        let parsed = AuthoringWorkflow::parse(
            &serde_json::to_vec(&valid).expect("valid json"),
            ResourceLimits::default(),
        )
        .expect("valid tools");
        let parsed_invalid = AuthoringWorkflow::parse(
            &serde_json::to_vec(&invalid).expect("invalid json"),
            ResourceLimits::default(),
        );

        assert_eq!(parsed.tools["jq"].version, "1.7.1");
        assert!(parsed.validate(ResourceLimits::default()).is_empty());
        assert!(parsed_invalid.is_err());
    }

    #[test]
    fn legacy_node_triggers_are_rejected_with_the_clean_break_code() {
        let legacy = json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "legacy", "entry": ["start"]},
            "nodes": [{
                "id": "start",
                "operation": "core.mapping",
                "triggers": {"event": {"name": "node.other.succeeded"}}
            }]
        });

        let diagnostics = AuthoringWorkflow::parse(
            &serde_json::to_vec(&legacy).expect("legacy json"),
            ResourceLimits::default(),
        )
        .expect_err("legacy triggers must be rejected");

        assert_eq!(diagnostics[0].code, "triggers_removed");
        assert_eq!(diagnostics[0].path, "nodes[0].triggers");

        let direct = serde_json::from_value::<AuthoringWorkflow>(legacy)
            .expect_err("direct serde readers must reject legacy triggers");
        assert!(direct.to_string().contains("triggers_removed"));
    }

    #[test]
    fn http_envelope_menus_require_failed_coverage_and_accept_disjoint_error_predicates() {
        let document = json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "http-menu", "entry": ["request"]},
            "nodes": [
                {"id": "request", "operation": "FLEKTOR.HTTP:REQUEST", "input": {
                    "response": {"mode": "envelope"}
                }},
                {"id": "ok", "operation": "core.mapping"},
                {"id": "notFound", "operation": "core.mapping"},
                {"id": "error", "operation": "core.mapping"}
            ],
            "edges": [
                {"from": "request", "to": {"any": [
                    {"node": "ok", "when": {"$eq": ["@node.request.output.statusCode", 200]}},
                    {"node": "notFound", "when": {"$eq": ["@node.request.output.statusCode", 404]}},
                    {"node": "error", "when": {"$all": [
                        {"$gte": ["@node.request.output.statusCode", 400]},
                        {"$not": {"$eq": ["@node.request.output.statusCode", 404]}}
                    ]}}
                ]}},
                {"from": {"node": "request", "on": "failed"}, "to": "error"}
            ]
        });

        let mut parsed = AuthoringWorkflow::parse(
            &serde_json::to_vec(&document).expect("http menu json"),
            ResourceLimits::default(),
        )
        .expect("http menu parses");
        let diagnostics = parsed.validate(ResourceLimits::default());

        assert!(
            !diagnostics
                .iter()
                .any(|item| { item.code == "http_edges_incomplete" || item.code == "out_overlap" }),
            "{diagnostics:?}"
        );

        parsed.edges.pop();
        let diagnostics = parsed.validate(ResourceLimits::default());
        assert!(
            diagnostics
                .iter()
                .any(|item| item.code == "http_edges_incomplete")
        );

        parsed.edges_exhaustive = Some(false);
        let diagnostics = parsed.validate(ResourceLimits::default());
        assert!(
            !diagnostics
                .iter()
                .any(|item| item.code == "http_edges_incomplete")
        );
    }

    #[test]
    fn http_lint_rejects_error_handler_predicate_that_matches_200() {
        // Arrange
        let document = AuthoringWorkflow::parse(
            br#"{
                "apiVersion": "1.0.0",
                "workflow": {"id": "http-lint", "entry": ["request"]},
                "nodes": [
                    {"id": "request", "operation": "FLEKTOR.HTTP:REQUEST", "input": {
                        "response": {"mode": "envelope"}
                    }},
                    {"id": "ok", "operation": "core.mapping"},
                    {"id": "ErrorHandler", "operation": "core.end", "input": {
                        "terminal": true,
                        "statusCode": 424
                    }}
                ],
                "edges": [{"from": "request", "to": {"any": [
                    {"node": "ok", "when": {"$all": [
                        {"$gte": ["@node.request.output.statusCode", 200]},
                        {"$lt": ["@node.request.output.statusCode", 300]}
                    ]}},
                    {"node": "ErrorHandler", "when": {"$not": {
                        "$eq": ["@node.request.output.statusCode", 404]
                    }}}
                ]}}]
            }"#,
            ResourceLimits::default(),
        )
        .expect("lint document parses");

        // Act
        let diagnostics = document.validate(ResourceLimits::default());

        // Assert
        assert!(diagnostics.iter().any(|diagnostic| {
            diagnostic.code == "http_error_handler_matches_success"
                && diagnostic.subject.as_deref() == Some("ErrorHandler")
        }));
    }

    #[test]
    fn weighted_edges_accept_only_positive_exclusive_menus() {
        let base = json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "weighted", "entry": ["source"]},
            "nodes": [
                {"id": "source", "operation": "core.mapping"},
                {"id": "canary", "operation": "core.mapping"},
                {"id": "standard", "operation": "core.mapping"}
            ],
            "edges": [{
                "from": "source",
                "to": {"any": [
                    {"node": "canary", "weight": 10},
                    {"node": "standard", "weight": 90}
                ], "select": "weighted"}
            }]
        });

        let valid = AuthoringWorkflow::parse(
            &serde_json::to_vec(&base).expect("weighted json"),
            ResourceLimits::default(),
        )
        .expect("weighted menu parses");
        assert!(valid.validate(ResourceLimits::default()).is_empty());

        let mut mixed = base.clone();
        mixed["edges"][0]["to"]["any"][1]["when"] =
            json!({"$eq": ["@node.source.output.tier", "standard"]});
        let mixed = AuthoringWorkflow::parse(
            &serde_json::to_vec(&mixed).expect("mixed json"),
            ResourceLimits::default(),
        )
        .expect("mixed menu remains structurally valid");
        assert!(
            mixed
                .validate(ResourceLimits::default())
                .iter()
                .any(|diagnostic| diagnostic.code == "weighted_mixed_with_when")
        );

        let mut fan_out = base.clone();
        fan_out["edges"][0]["to"] = json!({
            "all": [{"node": "canary", "weight": 10}]
        });
        let fan_out = AuthoringWorkflow::parse(
            &serde_json::to_vec(&fan_out).expect("fan-out json"),
            ResourceLimits::default(),
        )
        .expect("fan-out remains structurally valid");
        assert!(
            fan_out
                .validate(ResourceLimits::default())
                .iter()
                .any(|diagnostic| diagnostic.code == "weighted_on_non_menu")
        );

        let mut zero = base.clone();
        zero["edges"][0]["to"]["any"][0]["weight"] = json!(0);
        let zero = AuthoringWorkflow::parse(
            &serde_json::to_vec(&zero).expect("zero-weight json"),
            ResourceLimits::default(),
        )
        .expect("zero weight remains structurally valid");
        assert!(
            zero.validate(ResourceLimits::default())
                .iter()
                .any(|diagnostic| diagnostic.code == "invalid_weight")
        );

        let mut bare = base.clone();
        bare["edges"][0]["to"]["any"] = json!(["canary", {"node": "standard", "weight": 90}]);
        let bare = AuthoringWorkflow::parse(
            &serde_json::to_vec(&bare).expect("bare-leaf json"),
            ResourceLimits::default(),
        )
        .expect("bare weighted leaves remain structurally valid");
        assert!(
            bare.validate(ResourceLimits::default())
                .iter()
                .any(|diagnostic| diagnostic.code == "weighted_bare_leaf")
        );

        let mut hash = base.clone();
        hash["edges"][0]["to"]["select"] = json!("hash");
        assert!(
            AuthoringWorkflow::parse(
                &serde_json::to_vec(&hash).expect("hash json"),
                ResourceLimits::default(),
            )
            .is_err()
        );

        let mut percent = base;
        percent["edges"][0]["to"]["any"][0]["percent"] = json!(10);
        assert!(
            AuthoringWorkflow::parse(
                &serde_json::to_vec(&percent).expect("percent json"),
                ResourceLimits::default(),
            )
            .is_err()
        );
    }

    #[test]
    fn slim_export_rejects_unknown_nodes_and_invalid_sources() {
        let document = AuthoringWorkflow::parse(
            br#"{
                "apiVersion": "1.0.0",
                "workflow": {"id": "export", "entry": ["finish"]},
                "nodes": [
                    {"id": "finish", "operation": "core.end", "input": {
                        "export": {
                            "from": "remote",
                            "nodes": ["later", {"id": "finish", "from": "eventual"}]
                        }
                    }},
                    {"id": "later", "operation": "core.mapping"}
                ]
            }"#,
            ResourceLimits::default(),
        )
        .expect("export document parses");

        let diagnostics = document.validate(ResourceLimits::default());

        assert_eq!(
            diagnostics
                .iter()
                .filter(|diagnostic| diagnostic.code == "unknown_export_node")
                .count(),
            0
        );
        assert_eq!(
            diagnostics
                .iter()
                .filter(|diagnostic| diagnostic.code == "invalid_export")
                .count(),
            3
        );
    }

    #[test]
    fn batch_trigger_conflicts_are_reported_by_authoring_validation() {
        let mut document = AuthoringWorkflow {
            api_version: "1.0.0".into(),
            workflow: WorkflowMetadata {
                id: "invalid-batch".into(),
                entry: vec!["start".into()],
                ..Default::default()
            },
            nodes: vec![AuthoringNode {
                id: "start".into(),
                operation: "core.mapping".into(),
                ..Default::default()
            }],
            event_catalog: Some(
                serde_json::from_value(json!({
                    "revision": "1",
                    "events": {
                        "order.cancelled": {
                            "name": "order.cancelled",
                            "schema": {"type": "object"}
                        }
                    }
                }))
                .expect("event catalog"),
            ),
            ..Default::default()
        };
        document.workflow.invocation_triggers = vec![InvocationTrigger {
            id: "orders".into(),
            source: TriggerSource::Schedule {
                schedule_id: "nightly".into(),
            },
            target: InvocationTarget::default(),
            key: None,
            input: ValueExpression::Literal(json!({})),
            idempotency: ValueExpression::Literal(Value::String("run".into())),
            cancel_on: Some(CancelOn {
                event: "order.cancelled".into(),
                match_expression: None,
                timeout_ms: 1_000,
            }),
            cancel_previous: None,
            flow_control: None,
            batch: Some(BatchControl {
                max_size: 2,
                timeout_ms: 1_000,
                key: None,
                predicate: None,
            }),
        }];

        let diagnostics = document.validate(ResourceLimits::default());

        assert_eq!(diagnostics.len(), 1);
        assert_eq!(diagnostics[0].code, "invalid_document");
        assert_eq!(
            diagnostics[0].reference.as_deref(),
            Some("invalid durable command: <redacted>")
        );
    }

    #[test]
    fn a_document_that_does_not_decode_says_which_node_or_edge_is_wrong() {
        // Arrange
        let document = |nodes: Value, edges: Value| {
            serde_json::to_vec(&json!({
                "apiVersion": "1.0.0",
                "workflow": {"id": "w", "entry": ["a"]},
                "nodes": nodes,
                "edges": edges,
            }))
            .expect("document")
        };
        let good = json!({"id": "a", "operation": "core.end", "input": {}});
        let cases = [
            (
                document(json!([good, {"id": "b", "operation": 7}]), json!([])),
                "nodes[1]",
            ),
            (document(json!([good]), json!([{"from": "a"}])), "edges[0]"),
        ];

        for (bytes, path) in cases {
            // Act
            let diagnostics = AuthoringWorkflow::parse(&bytes, ResourceLimits::default())
                .expect_err("the document must be rejected");

            // Assert
            assert_eq!(diagnostics[0].code, "invalid_document");
            assert_eq!(diagnostics[0].path, path);
        }
    }

    #[test]
    fn trace_capture_policy_is_typed_and_rejects_impossible_node_outputs() {
        let unknown_field = AuthoringWorkflow::parse(
            br#"{
                "apiVersion":"1.0.0",
                "workflow":{"id":"trace","entry":["finish"],"trace":{"surprise":true}},
                "nodes":[{"id":"finish","operation":"core.end"}]
            }"#,
            ResourceLimits::default(),
        );
        assert!(unknown_field.is_err());

        let document = AuthoringWorkflow::parse(
            br#"{
                "apiVersion":"1.0.0",
                "workflow":{"id":"trace","entry":["finish"]},
                "nodes":[{
                    "id":"finish",
                    "operation":"core.end",
                    "trace":{"output":{"fields":["result"]}}
                }]
            }"#,
            ResourceLimits::default(),
        )
        .expect("trace policy parses");
        let diagnostics = document.validate(ResourceLimits::default());

        assert!(diagnostics.iter().any(|diagnostic| {
            diagnostic.code == "invalid_document" && diagnostic.path == "nodes[0].trace.output"
        }));
    }
}
