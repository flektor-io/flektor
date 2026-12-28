use std::collections::{BTreeMap, HashMap};
use std::fmt::{Debug, Formatter, Result as FmtResult};
use std::ops::Deref;
use std::sync::Arc;

use crate::domain::node::{NodeDefinition, NodeExecutionState};
use crate::domain::runtime::SecretScope;
use crate::domain::state::ExpressionFunctionMemoEntry;
use crate::domain::utils::JsonMap;
use crate::domain::workflow::WorkflowFunction;

#[derive(Clone, Debug, Default)]
/// Immutable workflow data made available to a node execution.
pub struct ExecutionSnapshot {
    /// Whether this registered workflow rejects null or missing decision operands.
    pub strict_null_comparisons: bool,
    /// Event payload that started the workflow or run.
    pub event: Arc<JsonMap>,
    /// Workflow context values visible to the node.
    pub context: Arc<JsonMap>,
    /// Runtime configuration values visible to the node.
    pub config: JsonMap,
    /// Constant values compiled with the workflow definition.
    pub consts: JsonMap,
    /// Mutable workflow variables at the current execution revision.
    pub variables: JsonMap,
    /// Cached values keyed by node identifier.
    pub node_cache: HashMap<String, serde_json::Value>,
    /// Durable extension state keyed by extension name.
    pub extensions_state: BTreeMap<String, JsonMap>,
    /// Outputs produced by completed nodes.
    pub node_outputs: HashMap<String, JsonMap>,
    /// Latest execution state for each node.
    pub node_statuses: HashMap<String, NodeExecutionState>,
    /// Errors recorded for the nodes that this node refers to.
    pub node_errors: HashMap<String, serde_json::Value>,
    /// Element of the innermost loop that runs this node.
    pub item: Option<serde_json::Value>,
    /// Elements of the enclosing loops, keyed by the name that each loop gives to its element.
    pub item_bindings: JsonMap,
}

#[derive(Clone, Default)]
/// Validated node definition and the execution snapshot resolved for its inputs.
pub struct ResolvedInput {
    /// Node definition whose inputs were resolved.
    pub node: Arc<NodeDefinition>,
    /// Values resolved for this node's declared input schema.
    pub values: JsonMap,
    /// Shared immutable snapshot used to resolve the node input.
    pub snapshot: Arc<ExecutionSnapshot>,
    /// Cache generation associated with the resolved input snapshot.
    pub cache_generation: i64,
    #[doc(hidden)]
    /// Successful application function values consumed by this input evaluation.
    pub expression_function_results: Vec<ExpressionFunctionMemoEntry>,
    #[doc(hidden)]
    /// Workflow declarations used by the application function resolver.
    pub expression_function_declarations: Vec<WorkflowFunction>,
    #[doc(hidden)]
    pub circuit_breaker_key: Option<String>,
    #[doc(hidden)]
    pub secret_scope: Option<Arc<SecretScope>>,
}

impl Deref for ResolvedInput {
    type Target = ExecutionSnapshot;

    fn deref(&self) -> &Self::Target {
        &self.snapshot
    }
}

impl ResolvedInput {
    /// Returns the event values from the shared execution snapshot.
    pub fn event(&self) -> &JsonMap {
        &self.snapshot.event
    }

    /// Returns workflow context values from the shared snapshot.
    pub fn context(&self) -> &JsonMap {
        &self.snapshot.context
    }

    /// Returns workflow variables from the shared snapshot.
    pub fn variables(&self) -> &JsonMap {
        &self.snapshot.variables
    }

    /// Returns runtime configuration values from the shared snapshot.
    pub fn config(&self) -> &JsonMap {
        &self.snapshot.config
    }

    /// Returns outputs produced by completed nodes.
    pub fn node_outputs(&self) -> &HashMap<String, JsonMap> {
        &self.snapshot.node_outputs
    }

    /// Returns the latest execution state for each node.
    pub fn node_statuses(&self) -> &HashMap<String, NodeExecutionState> {
        &self.snapshot.node_statuses
    }
}

impl Debug for ResolvedInput {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        let mut debug = formatter.debug_struct("ResolvedInput");
        debug
            .field("node", &self.node)
            .field("cache_generation", &self.cache_generation)
            .field(
                "secret_scope",
                &self.secret_scope.as_ref().map(|_| "<active>"),
            );
        if let Some(scope) = &self.secret_scope {
            let redacted = scope.redact_value(&serde_json::Value::Object(self.values.clone()));
            debug.field("values", &redacted);
        } else {
            debug.field("values", &self.values);
        }
        debug.finish()
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::node::{
        Arc, ExecutionSnapshot, HashMap, JsonMap, NodeDefinition, NodeExecutionState,
        ResolvedInput, SecretScope,
    };
    use crate::domain::runtime::SecretString;

    #[test]
    fn a_resolved_input_dereferences_into_its_snapshot() {
        // Arrange
        let snapshot = Arc::new(ExecutionSnapshot {
            event: Arc::new(JsonMap::from_iter([("a".into(), serde_json::json!(1))])),
            node_outputs: HashMap::from([(
                "load".to_string(),
                JsonMap::from_iter([("rows".into(), serde_json::json!(1))]),
            )]),
            node_statuses: HashMap::from([("load".to_string(), NodeExecutionState::Succeeded)]),
            ..ExecutionSnapshot::default()
        });
        let input = ResolvedInput {
            snapshot,
            ..ResolvedInput::default()
        };

        // Act
        let event = &input.event;
        let outputs = input.node_outputs();
        let statuses = input.node_statuses();

        // Assert
        assert_eq!(event["a"], 1);
        assert_eq!(outputs.len(), 1);
        assert_eq!(statuses.get("load"), Some(&NodeExecutionState::Succeeded));
    }

    #[test]
    fn the_debug_form_shows_the_values_when_there_is_no_secret_scope() {
        // Arrange
        let input = ResolvedInput {
            values: JsonMap::from_iter([("token".into(), serde_json::json!("abc123"))]),
            ..ResolvedInput::default()
        };

        // Act
        let rendered = format!("{input:?}");

        // Assert
        assert!(rendered.contains("ResolvedInput"));
        assert!(rendered.contains("abc123"));
        assert!(rendered.contains("secret_scope: None"));
    }

    #[test]
    fn the_debug_form_redacts_the_values_when_a_secret_scope_is_active() {
        // Arrange
        let scope = SecretScope::new(HashMap::from([(
            "token".to_string(),
            SecretString::new("abc123"),
        )]));
        let input = ResolvedInput {
            values: JsonMap::from_iter([("token".into(), serde_json::json!("abc123"))]),
            secret_scope: Some(Arc::new(scope)),
            ..ResolvedInput::default()
        };

        // Act
        let rendered = format!("{input:?}");

        // Assert
        assert!(rendered.contains("<active>"));
        assert!(!rendered.contains("abc123"));
    }

    #[test]
    fn a_resolved_input_clones_with_its_shared_snapshot() {
        // Arrange
        let input = ResolvedInput::default();

        // Act
        let cloned = input.clone();

        // Assert
        assert_eq!(cloned.cache_generation, input.cache_generation);
        assert!(cloned.values.is_empty());
    }

    #[test]
    fn resolved_input_accessors_expose_the_snapshot_without_copying_values() {
        // Arrange
        let snapshot = Arc::new(ExecutionSnapshot {
            event: Arc::new(JsonMap::from_iter([(
                "event".into(),
                serde_json::json!(true),
            )])),
            context: Arc::new(JsonMap::from_iter([(
                "tenant".into(),
                serde_json::json!("ar"),
            )])),
            config: JsonMap::from_iter([("mode".into(), serde_json::json!("safe"))]),
            variables: JsonMap::from_iter([("count".into(), serde_json::json!(2))]),
            ..ExecutionSnapshot::default()
        });
        let input = ResolvedInput {
            node: Arc::new(NodeDefinition::default()),
            values: JsonMap::from_iter([("value".into(), serde_json::json!(7))]),
            snapshot,
            cache_generation: 3,
            circuit_breaker_key: None,
            secret_scope: None,
            ..ResolvedInput::default()
        };

        // Act
        let event = input.event();
        let context = input.context();
        let config = input.config();
        let variables = input.variables();

        // Assert
        assert_eq!(event["event"], true);
        assert_eq!(context["tenant"], "ar");
        assert_eq!(config["mode"], "safe");
        assert_eq!(variables["count"], 2);
        assert_eq!(input.cache_generation, 3);
        assert!(input.node_outputs().is_empty());
        assert!(input.node_statuses().is_empty());
    }
}
