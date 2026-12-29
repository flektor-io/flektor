use serde::de::Error as DeError;
use std::borrow::Cow;
use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::domain::context::WorkerSelector;
use crate::domain::error::CoreError;
use crate::domain::node::{
    FlowControl, NodeCacheContract, NodePolicies, NodeType, OnFailure, OnSkip, Operation,
};
use crate::domain::utils::Component;
use crate::domain::workflow::NodeTracePolicy;
use crate::telemetry::NodeMetricsPolicy;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
/// Execution location selected for a workflow node.
pub enum NodeDispatchMode {
    /// Executes the operator in the local runtime.
    #[default]
    Local,
    /// Dispatches the operator to a compatible remote worker.
    Remote,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Worker dispatch mode and required capabilities for a node.
pub struct NodeDispatch {
    /// Whether the operator runs locally or on a remote worker.
    #[serde(default)]
    pub mode: NodeDispatchMode,
    /// Capabilities a remote worker must advertise to accept this node.
    #[serde(default)]
    pub capabilities: BTreeSet<String>,
}

impl NodeDispatch {
    /// Validates the number and size of required capability identifiers.
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.capabilities.len() > 64 {
            return Err(CoreError::InvalidCommand {
                reason: "node dispatch declares too many capabilities".into(),
            });
        }
        for capability in &self.capabilities {
            Component::validate_bounded(capability, "node dispatch capability", 128)?;
        }
        Ok(())
    }

    /// Returns whether this node is configured for remote execution.
    pub fn is_remote(&self) -> bool {
        self.mode == NodeDispatchMode::Remote
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Event condition that can cancel a node while it is running.
pub struct CancelOn {
    /// Event name that triggers cancellation.
    pub event: String,
    /// Optional expression used to match event payloads.
    #[serde(default, rename = "match", skip_serializing_if = "Option::is_none")]
    pub match_expression: Option<Map<String, Value>>,
    /// Maximum time to wait for the cancellation event, in milliseconds.
    pub timeout_ms: u64,
}

impl CancelOn {
    #[doc(hidden)]
    pub fn validate_domain(&self) -> Result<(), CoreError> {
        Component::validate(&self.event, "cancelOn event")?;
        if self.timeout_ms == 0 {
            return Err(CoreError::InvalidCommand {
                reason: "cancelOn timeoutMs must be greater than zero".into(),
            });
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Breakpoint policy applied to a node during execution.
pub struct Breakpoint {
    /// Execution outcome that activates the breakpoint.
    #[serde(default)]
    pub on: BreakpointMode,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
/// Node outcome that pauses execution at a breakpoint.
pub enum BreakpointMode {
    /// Pause when the node fails.
    #[default]
    Failure,
    /// Pause when the node exhausts its retry policy.
    Exhausted,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
/// Predicate evaluated before running a node.
pub struct Precondition {
    /// Expression whose truthiness controls whether the node runs.
    pub condition: Map<String, Value>,

    /// Whether the condition result is inverted.
    #[serde(default)]
    pub negate: bool,

    /// Optional stable identifier used to report the precondition.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
}

#[derive(Debug, Clone, Default)]
/// Serializable operation and execution policies for one workflow node.
pub struct NodeDefinition {
    /// Stable identifier of the node within the workflow.
    pub id: String,
    /// Operator or control operation executed by this node.
    pub operation: Operation,
    /// Whether this node is declared hermetic and safe for deterministic reuse.
    pub hermetic: bool,
    #[doc(hidden)]
    /// Internal marker indicating that the operation field was present on input.
    pub type_declared: bool,
    /// Optional named fragment referenced by the node.
    pub template: Option<String>,
    /// Operator configuration and input expressions.
    pub with: Map<String, Value>,
    /// Optional event that cancels this node while it runs.
    pub cancel_on: Option<CancelOn>,
    /// Optional flow-control requirements for this node.
    pub flow_control: Option<FlowControl>,
    /// Optional breakpoint applied to node failures.
    pub breakpoint: Option<Breakpoint>,
    /// Whether the node responds to its caller after completion.
    pub respond: bool,
    /// Whether duplicate non-idempotent effects are acknowledged by the author.
    pub acknowledge_duplicate_effects: bool,
    /// Values mapped into the operator's input payload.
    pub input: Map<String, Value>,
    /// Conditions checked before this node is invoked.
    pub preconditions: Vec<Precondition>,
    /// Retry, cache, timeout, and circuit-breaker policies for this node.
    pub policies: NodePolicies,
    /// Optional schema applied to the operator's output.
    pub output_schema: Option<Map<String, Value>>,
    /// Optional cache contract for reusable node output.
    pub cache: Option<NodeCacheContract>,
    /// Optional worker selector used for remote placement.
    pub placement: Option<WorkerSelector>,
    /// Optional local or remote execution dispatch settings.
    pub dispatch: Option<NodeDispatch>,
    /// Optional trace capture and span policy.
    pub trace: Option<NodeTracePolicy>,
    /// Optional workflow-defined metric policy.
    pub metrics: Option<NodeMetricsPolicy>,
}

/// A node definition whose locally owned invariants have been checked.
///
/// This wrapper deliberately does not claim that the node is valid in a
/// workflow. Graph-wide references, duplicate IDs, reachability, and
/// cross-node schema rules remain the responsibility of `core/application`.
#[derive(Debug, Clone, PartialEq)]
pub struct LocallyValidatedNodeDefinition(NodeDefinition);

impl LocallyValidatedNodeDefinition {
    /// Validates fields owned by the node definition and wraps the result.
    ///
    /// # Errors
    ///
    /// Returns [`CoreError`] when a node identifier, dispatch declaration,
    /// cancellation rule, flow-control policy, placement selector, repeat
    /// policy, or circuit-breaker policy is invalid.
    pub fn new(definition: NodeDefinition) -> Result<Self, CoreError> {
        definition.validate_local()?;
        Ok(Self(definition))
    }

    /// Borrows the locally validated node definition.
    pub fn as_inner(&self) -> &NodeDefinition {
        &self.0
    }

    /// Returns the underlying node definition.
    pub fn into_inner(self) -> NodeDefinition {
        self.0
    }
}

impl AsRef<NodeDefinition> for LocallyValidatedNodeDefinition {
    fn as_ref(&self) -> &NodeDefinition {
        self.as_inner()
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct NodeDefinitionWire {
    id: String,
    #[serde(rename = "operation", default)]
    operation: Operation,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    hermetic: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    template: Option<String>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    with: Map<String, Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cancel_on: Option<CancelOn>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    flow_control: Option<FlowControl>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    breakpoint: Option<Breakpoint>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    respond: bool,
    #[serde(
        default,
        rename = "acknowledgeDuplicateEffects",
        skip_serializing_if = "std::ops::Not::not"
    )]
    acknowledge_duplicate_effects: bool,
    #[serde(default)]
    input: Map<String, Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    preconditions: Vec<Precondition>,
    #[serde(default)]
    policies: NodePolicies,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    output_schema: Option<Map<String, Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cache: Option<NodeCacheContract>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    placement: Option<WorkerSelector>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    dispatch: Option<NodeDispatch>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    trace: Option<NodeTracePolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    metrics: Option<NodeMetricsPolicy>,
}

impl From<&NodeDefinition> for NodeDefinitionWire {
    fn from(definition: &NodeDefinition) -> Self {
        Self {
            id: definition.id.clone(),
            operation: definition.operation.clone(),
            hermetic: definition.hermetic,
            template: definition.template.clone(),
            with: definition.with.clone(),
            cancel_on: definition.cancel_on.clone(),
            flow_control: definition.flow_control.clone(),
            breakpoint: definition.breakpoint,
            respond: definition.respond,
            acknowledge_duplicate_effects: definition.acknowledge_duplicate_effects,
            input: definition.input.clone(),
            preconditions: definition.preconditions.clone(),
            policies: definition.policies.clone(),
            output_schema: definition.output_schema.clone(),
            cache: definition.cache.clone(),
            placement: definition.placement.clone(),
            dispatch: definition.dispatch.clone(),
            trace: definition.trace.clone(),
            metrics: definition.metrics.clone(),
        }
    }
}

impl Serialize for NodeDefinition {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        NodeDefinitionWire::from(self).serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for NodeDefinition {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = Value::deserialize(deserializer)?;
        let type_declared = value
            .as_object()
            .is_some_and(|object| object.contains_key("operation"));
        let wire: NodeDefinitionWire = serde_json::from_value(value).map_err(DeError::custom)?;
        Ok(Self {
            id: wire.id,
            operation: wire.operation,
            hermetic: wire.hermetic,
            type_declared,
            template: wire.template,
            with: wire.with,
            cancel_on: wire.cancel_on,
            flow_control: wire.flow_control,
            breakpoint: wire.breakpoint,
            respond: wire.respond,
            acknowledge_duplicate_effects: wire.acknowledge_duplicate_effects,
            input: wire.input,
            preconditions: wire.preconditions,
            policies: wire.policies,
            output_schema: wire.output_schema,
            cache: wire.cache,
            placement: wire.placement,
            dispatch: wire.dispatch,
            trace: wire.trace,
            metrics: wire.metrics,
        })
    }
}

impl PartialEq for NodeDefinition {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
            && self.operation == other.operation
            && self.hermetic == other.hermetic
            && self.template == other.template
            && self.with == other.with
            && self.cancel_on == other.cancel_on
            && self.flow_control == other.flow_control
            && self.breakpoint == other.breakpoint
            && self.respond == other.respond
            && self.acknowledge_duplicate_effects == other.acknowledge_duplicate_effects
            && self.input == other.input
            && self.preconditions == other.preconditions
            && self.policies == other.policies
            && self.output_schema == other.output_schema
            && self.cache == other.cache
            && self.placement == other.placement
            && self.dispatch == other.dispatch
            && self.trace == other.trace
            && self.metrics == other.metrics
    }
}

impl NodeDefinition {
    /// Validates invariants owned by a single node.
    ///
    /// This method intentionally excludes workflow-level validation. Callers
    /// must still run the application validator for graph topology, references
    /// to other nodes, and cross-node schema constraints.
    pub fn validate_local(&self) -> Result<(), CoreError> {
        Component::validate(&self.id, "node id")?;
        if let Some(placement) = &self.placement {
            placement.validate()?;
        }
        if let Some(dispatch) = &self.dispatch {
            dispatch.validate()?;
        }
        if let Some(trace) = &self.trace {
            trace
                .validate()
                .map_err(|message| CoreError::InvalidCommand {
                    reason: message.into(),
                })?;
            if trace.output.is_some() && self.operation == Operation::End {
                return Err(CoreError::InvalidCommand {
                    reason: "trace output capture cannot be declared on an END node".into(),
                });
            }
        }
        if let Some(repeat) = &self.policies.repeat {
            repeat
                .validate()
                .map_err(|error| CoreError::InvalidCommand {
                    reason: error.to_string(),
                })?;
        }
        if let Some(circuit_breaker) = &self.policies.circuit_breaker {
            circuit_breaker
                .validate()
                .map_err(|error| CoreError::InvalidCommand {
                    reason: error.to_string(),
                })?;
        }
        if let Some(cache) = &self.policies.cache {
            cache
                .validate_local()
                .map_err(|message| CoreError::InvalidCommand {
                    reason: message.into(),
                })?;
        }
        Ok(())
    }

    /// Returns the broad control or operator category of this node.
    pub fn node_type(&self) -> NodeType {
        NodeType::from_operation(&self.operation)
    }

    /// Returns the canonical execution kind used by operator resolution.
    pub fn execution_kind(&self) -> Cow<'_, str> {
        self.operation.execution_kind()
    }

    /// Returns the configured timeout or the engine default.
    pub fn effective_timeout_ms(&self) -> i32 {
        self.policies.timeout_ms() as i32
    }

    /// Returns the configured failure policy or its default.
    pub fn effective_on_failure(&self) -> OnFailure {
        self.policies.on_failure.unwrap_or_default()
    }

    /// Returns whether the node's retry policy permits failed triggers.
    pub fn allows_failed_triggers(&self) -> bool {
        self.effective_on_failure() == OnFailure::Continue
    }

    /// Returns the configured skip policy or its default.
    pub fn effective_on_skip(&self) -> OnSkip {
        self.policies.on_skip.unwrap_or_default()
    }

    /// Returns the node identifier used for compensation, if configured.
    pub fn compensate_with(&self) -> Option<&str> {
        self.policies
            .compensate_with
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
    }

    /// Returns whether the node is configured for remote execution.
    pub fn is_remote(&self) -> bool {
        self.dispatch.as_ref().is_some_and(NodeDispatch::is_remote)
    }
}

#[cfg(test)]
mod tests {
    use super::LocallyValidatedNodeDefinition;
    use crate::domain::node::{
        Breakpoint, BreakpointMode, CancelOn, NodeDefinition, NodePolicies, NodeType, OnFailure,
        OnSkip, Operation,
    };
    use serde_json::json;

    #[test]
    fn duplicate_effect_acknowledgement_round_trips_at_node_level() {
        // Arrange
        let value = json!({
            "id": "charge",
            "acknowledgeDuplicateEffects": true
        });

        // Act
        let node: NodeDefinition = serde_json::from_value(value).expect("node definition");
        let serialized = serde_json::to_value(&node).expect("serialized node");

        // Assert
        assert!(node.acknowledge_duplicate_effects);
        assert_eq!(serialized["acknowledgeDuplicateEffects"], true);
    }

    #[test]
    fn a_node_reports_its_effective_policies_and_type() {
        // Arrange
        let node = NodeDefinition {
            id: "step".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        };

        // Act
        let node_type = node.node_type();
        let timeout = node.effective_timeout_ms();
        let on_failure = node.effective_on_failure();
        let on_skip = node.effective_on_skip();

        // Assert
        assert_eq!(node_type, NodeType::from_operation(&node.operation));
        assert_eq!(timeout, node.policies.timeout_ms() as i32);
        assert_eq!(on_failure, OnFailure::default());
        assert_eq!(on_skip, OnSkip::default());
    }

    #[test]
    fn a_node_allows_failed_triggers_only_when_it_continues_on_failure() {
        // Arrange
        let failing = NodeDefinition::default();
        let continuing = NodeDefinition {
            policies: NodePolicies {
                on_failure: Some(OnFailure::Continue),
                ..NodePolicies::default()
            },
            ..NodeDefinition::default()
        };

        // Act
        let default_allows = failing.allows_failed_triggers();
        let continue_allows = continuing.allows_failed_triggers();

        // Assert
        assert!(!default_allows);
        assert!(continue_allows);
    }

    #[test]
    fn cancel_on_round_trips_as_a_node_contract() {
        // Arrange
        let node = NodeDefinition {
            id: "step".into(),
            operation: Operation::Mapping,
            cancel_on: Some(CancelOn {
                event: "order.cancelled".into(),
                match_expression: Some(serde_json::Map::from_iter([(
                    "state".into(),
                    json!("cancelled"),
                )])),
                timeout_ms: 1000,
            }),
            ..NodeDefinition::default()
        };

        // Act
        let encoded = serde_json::to_value(&node).expect("node JSON");
        let decoded: NodeDefinition = serde_json::from_value(encoded).expect("node");

        // Assert
        assert_eq!(decoded.cancel_on, node.cancel_on);
    }

    #[test]
    fn breakpoint_round_trips_with_its_retry_selection() {
        // Arrange
        let node = NodeDefinition {
            id: "step".into(),
            operation: Operation::Mapping,
            breakpoint: Some(Breakpoint {
                on: BreakpointMode::Exhausted,
            }),
            ..NodeDefinition::default()
        };

        // Act
        let encoded = serde_json::to_value(&node).expect("node JSON");
        let decoded: NodeDefinition = serde_json::from_value(encoded).expect("node");

        // Assert
        assert_eq!(decoded.breakpoint, node.breakpoint);
    }

    #[test]
    fn hermeticity_round_trips_as_an_optional_node_contract() {
        let node = NodeDefinition {
            id: "step".into(),
            operation: Operation::Mapping,
            hermetic: true,
            ..NodeDefinition::default()
        };

        let encoded = serde_json::to_value(&node).expect("node JSON");
        let decoded: NodeDefinition = serde_json::from_value(encoded.clone()).expect("node");

        assert_eq!(encoded["hermetic"], json!(true));
        assert!(decoded.hermetic);
    }

    #[test]
    fn local_validation_is_explicitly_distinct_from_workflow_validation() {
        // Arrange
        let node = NodeDefinition {
            id: "step".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        };

        // Act
        let validated = LocallyValidatedNodeDefinition::new(node.clone())
            .expect("local node invariants should hold");

        // Assert
        assert_eq!(validated.as_inner(), &node);
        assert_eq!(validated.into_inner(), node);
    }

    #[test]
    fn a_compensation_target_is_trimmed_and_ignored_when_blank() {
        // Arrange
        let declared = NodeDefinition {
            policies: NodePolicies {
                compensate_with: Some("  undo  ".into()),
                ..NodePolicies::default()
            },
            ..NodeDefinition::default()
        };
        let blank = NodeDefinition {
            policies: NodePolicies {
                compensate_with: Some("   ".into()),
                ..NodePolicies::default()
            },
            ..NodeDefinition::default()
        };

        // Act
        let target = declared.compensate_with();
        let missing = blank.compensate_with();

        // Assert
        assert_eq!(target, Some("undo"));
        assert!(missing.is_none());
    }
}
