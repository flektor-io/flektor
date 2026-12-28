use serde_json::Value;
use std::collections::HashMap;
use std::fmt::Display;
use std::sync::{Arc, OnceLock};

use crate::expressions::path::{PathError, PathSegments};
use crate::{FunctionResolver, UnregisteredFunctionResolver};
use flektor_contracts::domain::context::ExecutionContext;
use flektor_contracts::domain::node::ResolvedInput;
use flektor_contracts::domain::runtime::SecretMode;
use flektor_contracts::domain::utils::JsonMap;
use flektor_contracts::domain::workflow::WorkflowFunction;

static UNREGISTERED_FUNCTIONS: UnregisteredFunctionResolver = UnregisteredFunctionResolver;

/// JSON object shared with its owner, which is copied only when an expression reads all of it.
#[doc(hidden)]
#[derive(Debug, Default)]
pub struct SharedObject {
    fields: Arc<JsonMap>,
    whole: OnceLock<Value>,
}

impl SharedObject {
    pub(crate) fn new(fields: Arc<JsonMap>) -> Self {
        Self {
            fields,
            whole: OnceLock::new(),
        }
    }

    pub(crate) fn fields(&self) -> &JsonMap {
        &self.fields
    }

    /// Returns the fields without copying them.
    pub(crate) fn share(&self) -> Arc<JsonMap> {
        Arc::clone(&self.fields)
    }

    pub(crate) fn whole(&self) -> &Value {
        self.whole
            .get_or_init(|| Value::Object(self.fields.as_ref().clone()))
    }

    /// Resolves a path with the results and errors of [`PathSegments::lookup_path`].
    pub(crate) fn lookup_path<'p>(&self, path: &'p str) -> Result<&Value, PathError<'p>> {
        match PathSegments::lookup_map_path(&self.fields, path) {
            Ok(value) => Ok(value),
            Err(PathError::KeyNotFound(key)) => Err(PathError::KeyNotFound(key)),
            Err(_) => PathSegments::lookup_path(self.whole(), path),
        }
    }
}

/// Resolves the current status of a workflow node by name.
pub trait StatusLookup {
    /// Returns the node status, or an empty string when it is unknown.
    fn status(&self, name: &str) -> String;

    /// Returns an output that the lookup holds itself, outside the environment's output table.
    fn node_output(&self, _name: &str) -> Option<&Value> {
        None
    }

    /// Returns the event that the lookup shares, which replaces the one of the environment.
    #[doc(hidden)]
    fn shared_event(&self) -> Option<&SharedObject> {
        None
    }

    /// Returns the context that the lookup shares, which replaces the one of the environment.
    #[doc(hidden)]
    fn shared_context(&self) -> Option<&SharedObject> {
        None
    }
}

impl<T> StatusLookup for HashMap<String, T>
where
    T: Display,
{
    fn status(&self, name: &str) -> String {
        self.get(name).map(ToString::to_string).unwrap_or_default()
    }
}

#[derive(Clone, Copy)]
/// Borrowed values and lookup tables available to expression evaluation.
pub struct Env<'a> {
    /// Event payload that started the workflow or node.
    pub event: &'a Value,
    /// Execution context exposed to expressions.
    pub context: &'a Value,
    /// Persisted outputs indexed by workflow node name.
    pub outputs: &'a HashMap<String, Value>,
    /// Errors recorded for workflow nodes.
    pub errors: &'a HashMap<String, Value>,
    /// Lookup used to resolve node execution statuses.
    pub statuses: &'a dyn StatusLookup,
    /// Policy for reading secret values during evaluation.
    pub secrets: SecretMode<'a>,
    /// Generation number used to invalidate cached expression results.
    pub cache_generation: i64,
    /// Workflow variables available to the expression.
    pub variables: &'a JsonMap,
    /// Configuration values available to the expression.
    pub config: &'a JsonMap,
    /// Constants available to the expression.
    pub consts: &'a JsonMap,
    /// Typed execution context for the current workflow attempt.
    pub execution: &'a ExecutionContext,
    /// Current item exposed while evaluating a collection expression.
    pub item: Option<&'a Value>,
    /// Elements of the enclosing loops, keyed by the name that each loop gives to its element.
    pub item_bindings: &'a JsonMap,
    /// Current accumulator exposed while reducing a collection.
    pub accumulator: Option<&'a Value>,
    /// Output overlay that takes precedence for one node name.
    pub current_output: Option<(&'a str, &'a Value)>,
    /// Rejects missing and null operands in comparisons and truthiness operations.
    pub strict_null_comparisons: bool,
    /// Functions declared by the workflow definition.
    pub function_declarations: &'a [WorkflowFunction],
    /// Synchronous resolver installed by a kernel or Host runtime.
    pub function_resolver: &'a dyn FunctionResolver,
}

impl<'a> Env<'a> {
    /// Returns an environment whose values are empty and whose secret policy denies access.
    pub fn empty() -> Env<'static> {
        static MAP: OnceLock<JsonMap> = OnceLock::new();
        static EXECUTION: OnceLock<ExecutionContext> = OnceLock::new();
        static NULL: OnceLock<Value> = OnceLock::new();
        Env {
            event: NULL.get_or_init(|| Value::Null),
            context: NULL.get_or_init(|| Value::Null),
            outputs: {
                static OUTPUTS: OnceLock<HashMap<String, Value>> = OnceLock::new();
                OUTPUTS.get_or_init(HashMap::new)
            },
            errors: {
                static ERRORS: OnceLock<HashMap<String, Value>> = OnceLock::new();
                ERRORS.get_or_init(HashMap::new)
            },
            statuses: {
                static STATUSES: OnceLock<HashMap<String, String>> = OnceLock::new();
                STATUSES.get_or_init(HashMap::new)
            },
            secrets: SecretMode::Deny,
            cache_generation: 0,
            variables: MAP.get_or_init(JsonMap::new),
            config: MAP.get_or_init(JsonMap::new),
            consts: MAP.get_or_init(JsonMap::new),
            execution: EXECUTION.get_or_init(ExecutionContext::default),
            item: None,
            item_bindings: MAP.get_or_init(JsonMap::new),
            accumulator: None,
            current_output: None,
            strict_null_comparisons: false,
            function_declarations: &[],
            function_resolver: &UNREGISTERED_FUNCTIONS,
        }
    }

    /// Looks up a node output, preferring the current output overlay when names match.
    pub fn output(&self, node: &str) -> Option<&'a Value> {
        match self.current_output {
            Some((name, value)) if name == node => Some(value),
            _ => self
                .outputs
                .get(node)
                .or_else(|| self.statuses.node_output(node)),
        }
    }

    /// Returns an environment with a temporary output for the named node.
    pub fn with_current_output(self, node: &'a str, output: &'a Value) -> Self {
        Self {
            current_output: Some((node, output)),
            ..self
        }
    }

    /// Returns an environment with the current collection item set.
    pub fn with_item(self, item: &'a Value) -> Self {
        Self {
            item: Some(item),
            ..self
        }
    }

    /// Returns an environment with the current collection accumulator set.
    pub fn with_accumulator(self, accumulator: &'a Value) -> Self {
        Self {
            accumulator: Some(accumulator),
            ..self
        }
    }

    /// Returns an environment with workflow function declarations installed.
    pub fn with_function_declarations(self, declarations: &'a [WorkflowFunction]) -> Self {
        Self {
            function_declarations: declarations,
            ..self
        }
    }

    /// Returns an environment with an application function resolver installed.
    pub fn with_function_resolver(self, resolver: &'a dyn FunctionResolver) -> Self {
        Self {
            function_resolver: resolver,
            ..self
        }
    }
}

#[derive(Clone, Default)]
/// Owned workflow data that can be viewed as a borrowed expression environment.
pub struct Environment {
    /// Event payload that started the workflow or node.
    pub event: Value,
    /// JSON execution context exposed to expressions.
    pub context: Value,
    /// Persisted outputs indexed by node name.
    pub node_output: HashMap<String, Value>,
    /// Errors recorded for workflow nodes.
    pub node_error: HashMap<String, Value>,
    /// Status strings indexed by workflow node name.
    pub node_status: HashMap<String, String>,
    /// Generation number used to invalidate cached expression results.
    pub cache_generation: i64,
    /// Workflow variables available to expressions.
    pub variables: JsonMap,
    /// Configuration values available to expressions.
    pub config: JsonMap,
    /// Constants available to expressions.
    pub consts: JsonMap,
    /// Typed execution context for the current workflow attempt.
    pub execution: ExecutionContext,
    /// Element of the innermost loop, when one is running.
    pub item: Option<Value>,
    /// Elements of the enclosing loops, keyed by the name that each loop gives to its element.
    pub item_bindings: JsonMap,
    /// Rejects missing and null operands in comparisons and truthiness operations.
    pub strict_null_comparisons: bool,
    /// Workflow-declared application functions.
    pub function_declarations: Vec<WorkflowFunction>,
}

impl Environment {
    /// Returns the data that the node of `input` reads when it evaluates its own expressions.
    pub fn for_input(input: &ResolvedInput, execution: &ExecutionContext) -> Self {
        Self {
            event: Value::Object(input.event().clone()),
            context: Value::Object(input.context().clone()),
            node_output: input
                .node_outputs()
                .iter()
                .map(|(name, value)| (name.clone(), Value::Object(value.clone())))
                .collect(),
            node_error: input.node_errors.clone(),
            node_status: input
                .node_statuses()
                .iter()
                .map(|(name, status)| (name.clone(), status.to_string()))
                .collect(),
            cache_generation: input.cache_generation,
            variables: input.variables().clone(),
            config: input.config().clone(),
            consts: input.consts.clone(),
            execution: execution.clone(),
            item: input.item.clone(),
            item_bindings: input.item_bindings.clone(),
            strict_null_comparisons: input.strict_null_comparisons,
            function_declarations: input.expression_function_declarations.clone(),
        }
    }

    /// Borrows this owned environment for expression evaluation.
    pub fn as_env(&self) -> Env<'_> {
        Env {
            event: &self.event,
            context: &self.context,
            outputs: &self.node_output,
            errors: &self.node_error,
            statuses: &self.node_status,
            secrets: SecretMode::Deny,
            cache_generation: self.cache_generation,
            variables: &self.variables,
            config: &self.config,
            consts: &self.consts,
            execution: &self.execution,
            strict_null_comparisons: self.strict_null_comparisons,
            function_declarations: &self.function_declarations,
            item: self.item.as_ref(),
            item_bindings: &self.item_bindings,
            accumulator: None,
            ..Env::empty()
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::{Env, HashMap, SharedObject, Value};
    use crate::expressions::path::PathSegments;
    use serde_json::json;

    #[test]
    fn a_shared_object_resolves_paths_like_an_owned_value() {
        // Arrange
        let owned = json!({"a": {"b": [1, {"c": null}]}, "0": "zero", "text": "x"});
        let fields = Arc::new(owned.as_object().expect("object").clone());

        for path in [
            "a",
            "a.b",
            "a.b[1].c",
            "a.b.1.c",
            "a.b[7]",
            "a.missing",
            "missing",
            "text.x",
            "text[0]",
            "0",
            "[0]",
            "[3].a",
            "$",
            "$.a",
            "$a",
            "",
            " ",
            "a..b",
            "a.",
            "a[",
            "a[x]",
        ] {
            // Act
            let shared = SharedObject::new(Arc::clone(&fields));
            let actual = shared.lookup_path(path);

            // Assert
            let expected = PathSegments::lookup_path(&owned, path);
            assert_eq!(
                format!("{actual:?}"),
                format!("{expected:?}"),
                "path {path:?}"
            );
        }
    }

    #[test]
    fn a_shared_object_is_copied_only_when_it_is_read_whole() {
        // Arrange
        let fields = Arc::new(json!({"a": {"b": 1}}).as_object().expect("object").clone());
        let shared = SharedObject::new(Arc::clone(&fields));

        // Act
        let value = shared.lookup_path("a.b").expect("value");

        // Assert
        assert_eq!(value, &json!(1));
        assert!(shared.lookup_path("a.missing").is_err());
        assert!(shared.whole.get().is_none());
        assert_eq!(shared.whole(), &json!({"a": {"b": 1}}));
    }

    fn base<'a>(
        outputs: &'a HashMap<String, Value>,
        statuses: &'a HashMap<String, String>,
    ) -> Env<'a> {
        Env {
            outputs,
            statuses,
            ..Env::empty()
        }
    }

    #[test]
    fn the_overlay_wins_over_the_persisted_output() {
        // Arrange
        let statuses = HashMap::new();
        let outputs = HashMap::from([("act".to_string(), json!({"n": 1}))]);
        let current = json!({"n": 2});

        let env = base(&outputs, &statuses).with_current_output("act", &current);

        // Act

        assert_eq!(env.output("act"), Some(&current));

        // Assert
        assert_eq!(
            env.outputs.get("act"),
            Some(&json!({"n": 1})),
            "la tabla persistida no se toca: el overlay se superpone, no muta"
        );
    }

    #[test]
    fn the_overlay_does_not_shadow_other_nodes() {
        // Arrange
        let statuses = HashMap::new();
        let outputs = HashMap::from([
            ("act".to_string(), json!({"n": 1})),
            ("otra".to_string(), json!({"n": 9})),
        ]);
        let current = json!({"n": 2});

        let env = base(&outputs, &statuses).with_current_output("act", &current);

        // Act

        assert_eq!(env.output("otra"), Some(&json!({"n": 9})));

        // Assert
        assert_eq!(env.output("inexistente"), None);
    }

    #[test]
    fn without_an_overlay_the_lookup_is_the_plain_table() {
        // Arrange
        let statuses = HashMap::new();
        let outputs = HashMap::from([("act".to_string(), json!({"n": 1}))]);

        let env = base(&outputs, &statuses);

        // Act

        assert_eq!(env.output("act"), Some(&json!({"n": 1})));

        // Assert
        assert_eq!(env.output("otra"), None);
    }
}
