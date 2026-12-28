use super::operator_eval::evaluate_operator_plan;
use flektor_contracts::domain::context::NODE_CACHE_METADATA_KEY;
use flektor_contracts::domain::utils::JsonMap;
use flektor_contracts::domain::utils::{ENGINE_SEMANTICS_VERSION, MAX_DEPTH, Version};
use flektor_contracts::domain::workflow::MAX_EXPRESSION_FUNCTION_ARGS;
use serde_json::{Map, Value};
#[cfg(feature = "decimal")]
use std::array::from_fn as ArrayFromFn;
use std::borrow::Cow;
use std::fmt::{Display, Formatter, Result as FmtResult};
use std::slice::from_ref as SliceFromRef;
use std::sync::Arc;

use crate::expressions::SharedObject;
#[cfg(feature = "decimal")]
use crate::expressions::decimal::{DecimalProgram, DecimalSpec, MAX_DECIMAL_VARS, decimal_error};
use crate::expressions::operators::{OperatorEvaluator, compile_plan_state};
use crate::{
    AtReference, ContextProfile, Env, EvaluationBudget, EvaluationLimits, ExprError,
    ExpressionDiagnostic, MathEvaluator, MathProgram, OperatorCatalog, OperatorId,
    OperatorPlanState, OperatorShape, PathSegments, ReferenceKind, ResultKind, Segment,
};
use flektor_contracts::domain::runtime::SecretMode;

/// Compiled, deterministic representation of a JSON expression.
///
/// An [`Expr`] owns an [`ExprPlan`] so callers can evaluate the same expression
/// against multiple [`Env`] values without reparsing references or operators.
/// The plan records the engine semantics version and exposes scheduling
/// dependencies.
#[derive(Debug, Clone)]
pub struct Expr {
    plan: ExprPlan,
}

impl Expr {
    /// Compiles a JSON expression into an executable plan.
    ///
    /// Compilation validates references and operators, records dependencies,
    /// and enforces expression depth and collection limits.
    ///
    /// # Errors
    ///
    /// Returns [`ExprError`] when the expression shape, reference, operator,
    /// numeric operation, or resource limits are invalid.
    ///
    /// # Panics
    ///
    /// This method does not panic for user-provided JSON values. Invalid input
    /// is returned as a typed error.
    ///
    /// # Examples
    ///
    /// ```
    /// use flektor_core::expressions::{Environment, Expr};
    /// use serde_json::json;
    ///
    /// let expression = Expr::compile(&json!({
    ///     "$eq": ["@event.kind", "order.created"]
    /// })).expect("expression should compile");
    ///
    /// let mut environment = Environment::default();
    /// environment.event = json!({"kind": "order.created"});
    ///
    /// let result = expression
    ///     .evaluate(&environment.as_env())
    ///     .expect("expression should evaluate");
    /// assert_eq!(result, json!(true));
    /// ```
    pub fn compile(value: &Value) -> Result<Self, ExprError> {
        Ok(Self {
            plan: ExprPlan::compile(value)?,
        })
    }

    /// Evaluates this compiled expression against an execution environment.
    ///
    /// # Errors
    ///
    /// Returns [`ExprError`] when a reference or operator cannot be evaluated
    /// under the selected environment and semantics.
    pub fn evaluate(&self, environment: &Env<'_>) -> Result<Value, ExprError> {
        self.plan.evaluate(environment)
    }

    /// Evaluates this expression with explicit per-evaluation resource limits.
    pub fn evaluate_with_limits(
        &self,
        environment: &Env<'_>,
        limits: EvaluationLimits,
    ) -> Result<Value, ExprError> {
        self.plan.evaluate_with_limits(environment, limits)
    }

    /// Lists the workflow data dependencies discovered while compiling this expression.
    pub fn dependencies(&self) -> Vec<ExpressionDependency> {
        self.plan.dependencies()
    }

    /// Returns the engine semantics version used by this compiled expression.
    pub fn semantics(&self) -> Version {
        self.plan.semantics()
    }
}

/// Internal expression plan with stable semantics and dependency metadata.
#[derive(Debug, Clone)]
pub struct ExprPlan {
    root: PlanNode,
    semantics: Version,
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// Category of workflow value read by a compiled expression.
pub enum ExpressionDependencyKind {
    /// Reads output produced by another node.
    NodeOutput,
    /// Reads the error produced by another node.
    NodeError,
    /// Reads the execution status of another node.
    NodeStatus,
    /// Reads the result cache metadata for another node.
    NodeCache,
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// A node-scoped value referenced by a compiled expression.
pub struct ExpressionDependency {
    /// Kind of value read by the expression.
    pub kind: ExpressionDependencyKind,
    /// Identifier of the referenced node.
    pub node: String,
    /// Optional path within the referenced value.
    pub path: String,
}

#[derive(Debug, Clone)]
pub(super) enum PlanNode {
    Literal(Value),
    Reference(CompiledReference),
    Array(Vec<PlanNode>),
    Object(Vec<(String, PlanNode)>),
    Operator {
        id: OperatorId,
        argument: Box<PlanNode>,
        state: OperatorPlanState,
    },
    Math {
        program: Arc<MathProgram>,
        variables: Option<Box<PlanNode>>,
    },
    #[cfg(feature = "decimal")]
    Decimal {
        program: DecimalProgram,
        variables: Vec<PlanNode>,
    },
}

#[derive(Debug, Clone)]
pub(super) struct CompiledReference {
    source: ReferenceSource,
}

#[derive(Debug, Clone)]
enum ReferenceSource {
    Event(OwnedPath),
    Error(OwnedPath),
    Context(OwnedPath),
    Consts(Option<OwnedPath>),
    Variables(Option<OwnedPath>),
    Config(Option<OwnedPath>),
    Execution(String),
    Secret(String),
    NodeOutput {
        node: String,
        path: OwnedPath,
    },
    NodeError {
        node: String,
        path: OwnedPath,
    },
    NodeStatus(String),
    NodeCache {
        node: String,
        path: Option<OwnedPath>,
    },
    Item(Option<OwnedPath>),
    Accumulator(Option<OwnedPath>),
    Outcome(OwnedPath),
}

#[derive(Debug, Clone, Default)]
struct OwnedPath(Vec<OwnedSegment>);

#[derive(Debug, Clone)]
enum OwnedSegment {
    Key(String),
    Index(usize),
}

impl ExprPlan {
    /// Compiles an expression and pins the current engine semantics version.
    pub fn compile(value: &Value) -> Result<Self, ExprError> {
        Ok(Self {
            root: ExprPlan::compile_node(value, 0)?,
            semantics: ENGINE_SEMANTICS_VERSION,
        })
    }

    /// Checks an expression against a context profile and retains diagnostic paths.
    pub fn compile_with(
        value: &Value,
        profile: &ContextProfile,
        path: &str,
    ) -> Result<Self, ExpressionDiagnostic> {
        profile.check(value, path)?;
        Self::compile(value).map_err(|error| ExpressionDiagnostic::from_error(&error, path))
    }

    /// Evaluates the plan with the default resource limits.
    pub fn evaluate(&self, environment: &Env<'_>) -> Result<Value, ExprError> {
        self.evaluate_with_limits(environment, EvaluationLimits::default())
    }

    /// Evaluates the plan while enforcing the supplied resource limits.
    pub fn evaluate_with_limits(
        &self,
        environment: &Env<'_>,
        limits: EvaluationLimits,
    ) -> Result<Value, ExprError> {
        let mut budget = EvaluationBudget::new(limits)?;
        let evaluated = self.root.evaluate(environment, 0, &mut budget);
        let pending = budget.take_pending_functions();
        let value = match evaluated {
            Err(error)
                if matches!(
                    error,
                    ExprError::BudgetExceeded { .. }
                        | ExprError::BudgetLimitTooHigh { .. }
                        | ExprError::OutputSizeOverflow
                        | ExprError::CollectionTooLarge { .. }
                ) =>
            {
                return Err(error);
            }
            Err(_) if !pending.is_empty() => {
                return Err(ExprError::FunctionsPending(pending));
            }
            Err(error) => return Err(error),
            Ok(_) if !pending.is_empty() => {
                return Err(ExprError::FunctionsPending(pending));
            }
            Ok(value) => value,
        };
        budget.ensure_output_size(value.as_ref())?;
        Ok(value.into_owned())
    }

    /// Returns the semantics version pinned when this plan was compiled.
    pub fn semantics(&self) -> Version {
        self.semantics
    }

    /// Returns the unique node-scoped dependencies discovered in this plan.
    pub fn dependencies(&self) -> Vec<ExpressionDependency> {
        let mut dependencies = Vec::new();
        ExprPlan::collect_dependencies(&self.root, &mut dependencies);
        dependencies
    }
}

impl OwnedPath {
    fn parse(path: &str) -> Result<Self, ExprError> {
        let path = path.trim();
        let path = path
            .strip_prefix("$.")
            .or_else(|| {
                path.strip_prefix('$')
                    .map(|rest| rest.strip_prefix('.').unwrap_or(rest))
            })
            .unwrap_or(path);
        let mut segments = Vec::new();
        for segment in PathSegments::new(path) {
            segments.push(match segment? {
                Segment::Key(key) => OwnedSegment::Key(key.to_string()),
                Segment::Index(index) => OwnedSegment::Index(index),
            });
        }
        Ok(Self(segments))
    }

    fn lookup<'a>(&self, root: &'a Value) -> Result<&'a Value, ExprError> {
        let mut current = root;
        for segment in &self.0 {
            current = match segment {
                OwnedSegment::Key(key) => current
                    .as_object()
                    .and_then(|object| object.get(key))
                    .ok_or_else(|| ExprError::MissingPathKey { key: key.clone() })?,
                OwnedSegment::Index(index) => current
                    .as_array()
                    .and_then(|items| items.get(*index))
                    .ok_or(ExprError::MissingPathIndex { index: *index })?,
            };
        }
        Ok(current)
    }

    /// Looks the path up in the shared object, when there is one, or in `root`.
    fn lookup_input<'a>(
        &self,
        root: &'a Value,
        shared: Option<&'a SharedObject>,
    ) -> Result<&'a Value, ExprError> {
        match (shared, self.0.first()) {
            (Some(shared), Some(OwnedSegment::Key(_))) => self.lookup_map(shared.fields()),
            (Some(shared), _) => self.lookup(shared.whole()),
            (None, _) => self.lookup(root),
        }
    }

    /// Looks the path up in the loop element that its first segment names, when there is one.
    fn lookup_binding<'a>(&self, bindings: &'a JsonMap) -> Option<Result<&'a Value, ExprError>> {
        match self.0.first() {
            Some(OwnedSegment::Key(name)) if bindings.contains_key(name) => {
                Some(self.lookup_map(bindings))
            }
            _ => None,
        }
    }

    fn lookup_map<'a>(&self, map: &'a JsonMap) -> Result<&'a Value, ExprError> {
        let Some((first, rest)) = self.0.split_first() else {
            return Err(ExprError::msg("namespace root is not a borrowed path"));
        };
        let OwnedSegment::Key(key) = first else {
            return Err(ExprError::MissingPathIndex { index: 0 });
        };
        let mut current = map
            .get(key)
            .ok_or_else(|| ExprError::MissingPathKey { key: key.clone() })?;
        for segment in rest {
            current = match segment {
                OwnedSegment::Key(key) => current
                    .as_object()
                    .and_then(|object| object.get(key))
                    .ok_or_else(|| ExprError::MissingPathKey { key: key.clone() })?,
                OwnedSegment::Index(index) => current
                    .as_array()
                    .and_then(|items| items.get(*index))
                    .ok_or(ExprError::MissingPathIndex { index: *index })?,
            };
        }
        Ok(current)
    }
}

impl Display for OwnedPath {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        for (index, segment) in self.0.iter().enumerate() {
            if index > 0 {
                formatter.write_str(".")?;
            }
            match segment {
                OwnedSegment::Key(key) => formatter.write_str(key)?,
                OwnedSegment::Index(position) => write!(formatter, "{position}")?,
            }
        }
        Ok(())
    }
}

impl CompiledReference {
    pub(super) fn evaluate<'eval, 'ctx: 'eval>(
        &self,
        environment: &'eval Env<'ctx>,
    ) -> Result<Cow<'eval, Value>, ExprError> {
        let value = match &self.source {
            ReferenceSource::Event(path) => ExprPlan::resolve_missing_reference(
                path.lookup_input(environment.event, environment.statuses.shared_event())
                    .map(Cow::Borrowed),
                environment,
            )?,
            ReferenceSource::Error(path) => {
                let root = environment.errors.get("__current__").ok_or_else(|| {
                    ExprError::msg("@error is only available while evaluating retry_if")
                })?;
                if path.0.is_empty() {
                    Cow::Borrowed(root)
                } else {
                    ExprPlan::resolve_missing_reference(
                        path.lookup(root).map(Cow::Borrowed),
                        environment,
                    )?
                }
            }
            ReferenceSource::Context(path) => ExprPlan::resolve_missing_reference(
                path.lookup_input(environment.context, environment.statuses.shared_context())
                    .map(Cow::Borrowed),
                environment,
            )?,
            ReferenceSource::Consts(path) => ExprPlan::resolve_missing_reference(
                ExprPlan::lookup_namespace(environment.consts, path.as_ref()),
                environment,
            )?,
            ReferenceSource::Variables(path) => ExprPlan::resolve_missing_reference(
                ExprPlan::lookup_namespace(environment.variables, path.as_ref()),
                environment,
            )?,
            ReferenceSource::Config(path) => ExprPlan::resolve_missing_reference(
                ExprPlan::lookup_namespace(environment.config, path.as_ref()),
                environment,
            )?,
            ReferenceSource::Execution(field) => {
                Cow::Owned(ExprPlan::execution_value(field, environment)?)
            }
            ReferenceSource::Secret(name) => Cow::Owned(match environment.secrets {
                SecretMode::Deny => {
                    return Err(ExprError::msg("secret reference requires a lookup"));
                }
                SecretMode::Redact => Value::String("*****".into()),
                SecretMode::Expose(scope) => Value::String(
                    scope
                        .get(name)
                        .ok_or_else(|| ExprError::msg(format!("secret \"{name}\" not found")))?
                        .expose()
                        .to_string(),
                ),
            }),
            ReferenceSource::NodeOutput { node, path } => {
                let Some(root) = environment.output(node) else {
                    if environment.strict_null_comparisons {
                        return Ok(Cow::Owned(Value::Null));
                    }
                    return Err(ExprError::msg(format!(
                        "node \"{node}\" has no output data"
                    )));
                };
                ExprPlan::resolve_missing_reference(
                    path.lookup(root).map(Cow::Borrowed),
                    environment,
                )?
            }
            ReferenceSource::NodeError { node, path } => {
                let Some(root) = environment.errors.get(node) else {
                    if environment.strict_null_comparisons {
                        return Ok(Cow::Owned(Value::Null));
                    }
                    return Err(ExprError::msg(format!("node \"{node}\" has no error data")));
                };
                ExprPlan::resolve_missing_reference(
                    path.lookup(root).map(Cow::Borrowed),
                    environment,
                )?
            }
            ReferenceSource::NodeStatus(node) => {
                Cow::Owned(Value::String(environment.statuses.status(node)))
            }
            ReferenceSource::NodeCache { node, path } => {
                let cache = environment
                    .execution
                    .metadata
                    .get(NODE_CACHE_METADATA_KEY)
                    .and_then(Value::as_object)
                    .and_then(|caches| caches.get(node))
                    .cloned()
                    .unwrap_or_else(|| {
                        serde_json::json!({
                            "hit": false,
                            "storedAtMs": null,
                            "originExecutionId": null
                        })
                    });
                match path {
                    Some(path) => ExprPlan::resolve_missing_reference(
                        path.lookup(&cache).map(|value| Cow::Owned(value.clone())),
                        environment,
                    )?,
                    None => Cow::Owned(cache),
                }
            }
            ReferenceSource::Item(path) => {
                if let Some(bound) = path
                    .as_ref()
                    .and_then(|path| path.lookup_binding(environment.item_bindings))
                {
                    return ExprPlan::resolve_missing_reference(
                        bound.map(Cow::Borrowed),
                        environment,
                    );
                }
                let item = environment.item.ok_or_else(ExprError::no_current_item)?;
                path.as_ref().map_or(Ok(Cow::Borrowed(item)), |path| {
                    ExprPlan::resolve_missing_reference(
                        path.lookup(item).map(Cow::Borrowed),
                        environment,
                    )
                })?
            }
            ReferenceSource::Accumulator(path) => {
                let accumulator = environment.accumulator.ok_or_else(|| {
                    ExprError::msg("@accumulator is only available inside $reduce")
                })?;
                path.as_ref()
                    .map_or(Ok(Cow::Borrowed(accumulator)), |path| {
                        ExprPlan::resolve_missing_reference(
                            path.lookup(accumulator).map(Cow::Borrowed),
                            environment,
                        )
                    })?
            }
            ReferenceSource::Outcome(path) => {
                let root = environment
                    .execution
                    .metadata
                    .get("__flektor_outcome")
                    .ok_or_else(|| {
                        ExprError::msg("@outcome is only available inside a lifecycle hook")
                    })?;
                ExprPlan::resolve_missing_reference(
                    path.lookup(root).map(Cow::Borrowed),
                    environment,
                )?
            }
        };
        Ok(value)
    }
}

impl PlanNode {
    fn is_constant(&self) -> bool {
        match self {
            Self::Literal(_) => true,
            Self::Reference(_) => false,
            Self::Array(items) => items.iter().all(PlanNode::is_constant),
            Self::Object(fields) => fields.iter().all(|(_, value)| value.is_constant()),
            Self::Operator { id, argument, .. } => {
                *id != OperatorId::Call
                    && OperatorCatalog::lookup(id.name())
                        .is_some_and(|descriptor| descriptor.pure && argument.is_constant())
            }
            Self::Math { variables, .. } => variables
                .as_ref()
                .is_none_or(|variables| variables.is_constant()),
            #[cfg(feature = "decimal")]
            Self::Decimal { variables, .. } => variables.iter().all(PlanNode::is_constant),
        }
    }

    pub(super) fn evaluate<'eval, 'ctx: 'eval>(
        &'eval self,
        environment: &'eval Env<'ctx>,
        depth: usize,
        budget: &mut EvaluationBudget,
    ) -> Result<Cow<'eval, Value>, ExprError> {
        if depth > MAX_DEPTH {
            return Err(ExprError::msg(format!(
                "expression nests deeper than the {MAX_DEPTH} level limit"
            )));
        }
        match self {
            Self::Literal(value) => Ok(Cow::Borrowed(value)),
            Self::Reference(reference) => reference.evaluate(environment),
            Self::Array(items) => {
                let mut values = Vec::new();
                let mut output_bytes = 2usize;
                for item in items {
                    let value = item.evaluate(environment, depth + 1, budget)?;
                    budget.ensure_output_array_append(
                        &mut output_bytes,
                        values.is_empty(),
                        value.as_ref(),
                    )?;
                    values.push(value.into_owned());
                }
                let value = Value::Array(values);
                budget.charge_output(&value)?;
                Ok(Cow::Owned(value))
            }
            Self::Object(items) => {
                let mut map = Map::new();
                let mut output_bytes = 2usize;
                for (key, value) in items {
                    let value = value.evaluate(environment, depth + 1, budget)?;
                    budget.ensure_output_object_append(
                        &mut output_bytes,
                        map.is_empty(),
                        key,
                        value.as_ref(),
                    )?;
                    map.insert(key.clone(), value.into_owned());
                }
                let value = Value::Object(map);
                budget.charge_output(&value)?;
                Ok(Cow::Owned(value))
            }
            Self::Operator {
                id,
                argument,
                state,
            } => evaluate_operator_plan(*id, argument, state, environment, depth, budget)
                .map(Cow::Owned),
            Self::Math { program, variables } => {
                budget.charge_steps(1)?;
                let values = variables
                    .as_ref()
                    .map(|variables| variables.evaluate(environment, depth + 1, budget))
                    .transpose()?;
                let empty = JsonMap::new();
                let values = match values.as_ref() {
                    Some(values) => {
                        values
                            .as_ref()
                            .as_object()
                            .ok_or(ExprError::OperatorField {
                                operator: "$math",
                                field: "vars".to_string(),
                                issue: "must resolve to an object",
                            })?
                    }
                    None => &empty,
                };
                let value =
                    MathEvaluator::evaluate_program(program, values).map_err(ExprError::from)?;
                budget.charge_output(&value)?;
                Ok(Cow::Owned(value))
            }
            #[cfg(feature = "decimal")]
            Self::Decimal { program, variables } => {
                let mut values: [Value; MAX_DECIMAL_VARS] = ArrayFromFn(|_| Value::Null);
                for (index, variable) in variables.iter().enumerate() {
                    budget.charge_steps(1)?;
                    values[index] = variable
                        .evaluate(environment, depth + 1, budget)?
                        .into_owned();
                }
                program.evaluate(&values[..variables.len()]).map(Cow::Owned)
            }
        }
    }
}

impl ExprPlan {
    fn collect_dependencies(node: &PlanNode, dependencies: &mut Vec<ExpressionDependency>) {
        match node {
            PlanNode::Reference(reference) => match &reference.source {
                ReferenceSource::NodeOutput { node, path } => {
                    dependencies.push(ExpressionDependency {
                        kind: ExpressionDependencyKind::NodeOutput,
                        node: node.clone(),
                        path: path.to_string(),
                    });
                }
                ReferenceSource::NodeError { node, path } => {
                    dependencies.push(ExpressionDependency {
                        kind: ExpressionDependencyKind::NodeError,
                        node: node.clone(),
                        path: path.to_string(),
                    });
                }
                ReferenceSource::NodeStatus(node) => {
                    dependencies.push(ExpressionDependency {
                        kind: ExpressionDependencyKind::NodeStatus,
                        node: node.clone(),
                        path: String::new(),
                    });
                }
                ReferenceSource::NodeCache { node, path } => {
                    dependencies.push(ExpressionDependency {
                        kind: ExpressionDependencyKind::NodeCache,
                        node: node.clone(),
                        path: path.as_ref().map_or_else(String::new, ToString::to_string),
                    });
                }
                _ => {}
            },
            PlanNode::Array(items) => {
                for item in items {
                    ExprPlan::collect_dependencies(item, dependencies);
                }
            }
            PlanNode::Object(items) => {
                for (_, item) in items {
                    ExprPlan::collect_dependencies(item, dependencies);
                }
            }
            PlanNode::Operator { argument, .. } => {
                ExprPlan::collect_dependencies(argument, dependencies)
            }
            PlanNode::Math { variables, .. } => {
                if let Some(variables) = variables {
                    ExprPlan::collect_dependencies(variables, dependencies);
                }
            }
            #[cfg(feature = "decimal")]
            PlanNode::Decimal { variables, .. } => {
                for variable in variables {
                    ExprPlan::collect_dependencies(variable, dependencies);
                }
            }
            PlanNode::Literal(_) => {}
        }
    }

    fn compile_node(value: &Value, depth: usize) -> Result<PlanNode, ExprError> {
        if depth > MAX_DEPTH {
            return Err(ExprError::msg(format!(
                "expression nests deeper than the {MAX_DEPTH} level limit"
            )));
        }
        let node = match value {
            Value::String(text) if text.trim_start().starts_with('@') => {
                PlanNode::Reference(ExprPlan::compile_reference(text)?)
            }
            Value::Array(items) => PlanNode::Array(
                items
                    .iter()
                    .map(|item| ExprPlan::compile_node(item, depth + 1))
                    .collect::<Result<_, _>>()?,
            ),
            Value::Object(map) if map.len() == 1 => {
                if let Some((operator, argument)) = map.iter().next()
                    && operator.starts_with('$')
                {
                    #[cfg(feature = "decimal")]
                    if operator.eq_ignore_ascii_case("$decimal") {
                        let node = ExprPlan::compile_decimal_node(argument, depth + 1)?;
                        return ExprPlan::fold_constant(node);
                    }
                    let descriptor = OperatorCatalog::lookup(operator).ok_or_else(|| {
                        ExprError::UnknownOperator {
                            operator: operator.clone(),
                        }
                    })?;
                    ExprPlan::validate_operator_shape(descriptor.id, argument)?;
                    let state = compile_plan_state(descriptor.id, argument)?;
                    if descriptor.id == OperatorId::Math {
                        if let Some((formula, variables)) = ExprPlan::static_math_parts(argument) {
                            MathEvaluator::validate(argument).map_err(ExprError::from)?;
                            let program =
                                MathEvaluator::compile_program(formula).map_err(ExprError::from)?;
                            let variables = variables
                                .map(|variables| {
                                    ExprPlan::compile_node(variables, depth + 1).map(Box::new)
                                })
                                .transpose()?;
                            PlanNode::Math {
                                program: Arc::new(program),
                                variables,
                            }
                        } else {
                            PlanNode::Operator {
                                id: descriptor.id,
                                argument: Box::new(ExprPlan::compile_node(argument, depth + 1)?),
                                state,
                            }
                        }
                    } else {
                        PlanNode::Operator {
                            id: descriptor.id,
                            argument: Box::new(ExprPlan::compile_node(argument, depth + 1)?),
                            state,
                        }
                    }
                } else {
                    PlanNode::Object(
                        map.iter()
                            .map(|(key, value)| {
                                Ok((key.clone(), ExprPlan::compile_node(value, depth + 1)?))
                            })
                            .collect::<Result<_, ExprError>>()?,
                    )
                }
            }
            Value::Object(map) => PlanNode::Object(
                map.iter()
                    .map(|(key, value)| {
                        Ok((key.clone(), ExprPlan::compile_node(value, depth + 1)?))
                    })
                    .collect::<Result<_, ExprError>>()?,
            ),
            literal => PlanNode::Literal(literal.clone()),
        };
        ExprPlan::fold_constant(node)
    }

    fn static_math_parts(raw: &Value) -> Option<(&str, Option<&Value>)> {
        match raw {
            Value::String(formula) => Some((formula, None)),
            Value::Object(fields) => Some((fields.get("formula")?.as_str()?, fields.get("vars"))),
            _ => None,
        }
    }

    fn fold_constant(node: PlanNode) -> Result<PlanNode, ExprError> {
        let can_fold = matches!(&node, PlanNode::Operator { .. } | PlanNode::Math { .. });
        #[cfg(feature = "decimal")]
        let can_fold = can_fold || matches!(&node, PlanNode::Decimal { .. });
        if !can_fold || !node.is_constant() {
            return Ok(node);
        }
        let environment = Env::empty();
        let mut budget = EvaluationBudget::new(EvaluationLimits::default())?;
        match node.evaluate(&environment, 0, &mut budget) {
            Ok(value) => Ok(PlanNode::Literal(value.into_owned())),
            Err(_) => Ok(node),
        }
    }

    fn validate_operator_shape(id: OperatorId, raw: &Value) -> Result<(), ExprError> {
        let descriptor =
            OperatorCatalog::lookup(id.name()).ok_or_else(|| ExprError::UnknownOperator {
                operator: id.name().to_string(),
            })?;
        let operator = id.name();
        if id == OperatorId::Call {
            let function_name = raw
                .as_object()
                .and_then(|fields| fields.get("fn"))
                .and_then(Value::as_str)
                .ok_or(ExprError::FunctionNameDynamic)?;
            if function_name.trim_start().starts_with('@') {
                return Err(ExprError::FunctionNameDynamic);
            }
            let args = raw
                .as_object()
                .and_then(|fields| fields.get("args"))
                .and_then(Value::as_array)
                .ok_or(ExprError::OperatorField {
                    operator,
                    field: "args".into(),
                    issue: "must be an array",
                })?;
            if args.len() > usize::from(MAX_EXPRESSION_FUNCTION_ARGS) {
                return Err(ExprError::BudgetExceeded {
                    budget: "functionCalls",
                });
            }
        }
        match descriptor.shape {
            OperatorShape::Unary => {
                if raw.as_array().is_some_and(|arguments| arguments.len() != 1) {
                    return Err(ExprError::OperatorArity {
                        operator,
                        expected: "one argument",
                    });
                }
            }
            OperatorShape::FixedArray(expected) => {
                let Some(arguments) = raw.as_array() else {
                    return Err(ExprError::OperatorArity {
                        operator,
                        expected: "an array of arguments",
                    });
                };
                if arguments.len() != expected {
                    return Err(ExprError::OperatorArity {
                        operator,
                        expected: match expected {
                            0 => "no arguments",
                            1 => "one argument",
                            2 => "two arguments",
                            3 => "three arguments",
                            _ => "the declared number of arguments",
                        },
                    });
                }
            }
            OperatorShape::VariadicArray => {
                let Some(arguments) = raw.as_array() else {
                    return Err(ExprError::OperatorArity {
                        operator,
                        expected: "an array of arguments",
                    });
                };
                if arguments.is_empty()
                    && matches!(
                        id,
                        OperatorId::All
                            | OperatorId::Any
                            | OperatorId::Coalesce
                            | OperatorId::Merge
                    )
                {
                    return Err(ExprError::OperatorArity {
                        operator,
                        expected: "one or more arguments",
                    });
                }
            }
            OperatorShape::Object { required, optional } => {
                let Some(fields) = raw.as_object() else {
                    return Err(ExprError::OperatorField {
                        operator,
                        field: "<object>".to_string(),
                        issue: "must be an object",
                    });
                };
                for field in required {
                    let Some(value) = fields.get(*field) else {
                        return Err(ExprError::OperatorField {
                            operator,
                            field: (*field).to_string(),
                            issue: "is required",
                        });
                    };
                    ExprPlan::validate_static_field_kind(id, field, value)?;
                    if id == OperatorId::Sort && *field == "order" {
                        ExprPlan::validate_sort_order(value, "order")?;
                    }
                }
                for field in optional {
                    if let Some(value) = fields.get(*field) {
                        ExprPlan::validate_static_field_kind(id, field, value)?;
                        if id == OperatorId::Sort && *field == "order" {
                            ExprPlan::validate_sort_order(value, "order")?;
                        }
                    }
                }
                for field in fields.keys() {
                    if !required.contains(&field.as_str()) && !optional.contains(&field.as_str()) {
                        return Err(ExprError::OperatorField {
                            operator,
                            field: field.clone(),
                            issue: "is not declared",
                        });
                    }
                }
                if id == OperatorId::Hmac {
                    let key = fields.get("key").and_then(Value::as_str).ok_or(
                        ExprError::OperatorField {
                            operator,
                            field: "key".into(),
                            issue: "must be a direct @secret reference",
                        },
                    )?;
                    let reference =
                        AtReference::parse(key).map_err(|_| ExprError::OperatorField {
                            operator,
                            field: "key".into(),
                            issue: "must be a direct @secret reference",
                        })?;
                    if reference.kind != ReferenceKind::Secret {
                        return Err(ExprError::OperatorField {
                            operator,
                            field: "key".into(),
                            issue: "must be a direct @secret reference",
                        });
                    }
                }
            }
            OperatorShape::Aggregate => {
                if let Some(fields) = raw.as_object() {
                    let Some(from) = fields.get("from") else {
                        return Err(ExprError::OperatorField {
                            operator,
                            field: "from".to_string(),
                            issue: "is required",
                        });
                    };
                    ExprPlan::validate_static_field_kind(id, "from", from)?;
                    for field in fields.keys() {
                        if !["from", "where", "select"].contains(&field.as_str()) {
                            return Err(ExprError::OperatorField {
                                operator,
                                field: field.clone(),
                                issue: "is not declared",
                            });
                        }
                    }
                } else if !raw.is_array()
                    && ExprPlan::inferred_result_kind(raw).is_some_and(|kind| {
                        kind != ResultKind::Collection && kind != ResultKind::Any
                    })
                {
                    return Err(ExprError::OperatorField {
                        operator,
                        field: "from".to_string(),
                        issue: "must be an array or an expression that returns an array",
                    });
                }
            }
            OperatorShape::Formula => {
                if raw.is_string() {
                    return Ok(());
                }
                let Some(fields) = raw.as_object() else {
                    return Err(ExprError::OperatorField {
                        operator,
                        field: "formula".to_string(),
                        issue: "must be a string or an object containing a formula",
                    });
                };
                if !fields.contains_key("formula") {
                    return Err(ExprError::OperatorField {
                        operator,
                        field: "formula".to_string(),
                        issue: "is required",
                    });
                }
                for (field, value) in fields {
                    let Some(_) = descriptor
                        .fields
                        .iter()
                        .find(|descriptor| descriptor.name == field)
                    else {
                        return Err(ExprError::OperatorField {
                            operator,
                            field: field.clone(),
                            issue: "is not declared",
                        });
                    };
                    ExprPlan::validate_static_field_kind(id, field, value)?;
                }
            }
        }
        let arguments = match (descriptor.shape, raw.as_array()) {
            (OperatorShape::Unary, Some(arguments)) => Some(arguments.as_slice()),
            (OperatorShape::Unary, None) => Some(SliceFromRef(raw)),
            (OperatorShape::FixedArray(_), Some(arguments))
            | (OperatorShape::VariadicArray, Some(arguments)) => Some(arguments.as_slice()),
            _ => None,
        };
        if let Some(arguments) = arguments {
            for (index, expected) in descriptor.argument_kinds.iter().enumerate() {
                let Some(value) = arguments.get(index) else {
                    break;
                };
                if *expected != ResultKind::Any
                    && ExprPlan::inferred_result_kind(value)
                        .is_some_and(|actual| actual != *expected)
                {
                    return Err(ExprError::OperatorField {
                        operator,
                        field: format!("argument[{index}]"),
                        issue: match expected {
                            ResultKind::Boolean => "must be a boolean",
                            ResultKind::Number => "must be a number",
                            ResultKind::Text => "must be a string",
                            ResultKind::Collection => "must be an array",
                            ResultKind::Object => "must be an object",
                            ResultKind::Any => "has an invalid type",
                        },
                    });
                }
            }
        }
        Ok(())
    }

    fn validate_static_field_kind(
        id: OperatorId,
        field: &str,
        value: &Value,
    ) -> Result<(), ExprError> {
        let descriptor =
            OperatorCatalog::lookup(id.name()).ok_or_else(|| ExprError::UnknownOperator {
                operator: id.name().to_string(),
            })?;
        if matches!(id, OperatorId::Sort | OperatorId::SortBy) && field == "by" {
            if value
                .as_str()
                .is_some_and(|text| text.trim_start().starts_with('@'))
            {
                return Ok(());
            }
            ExprPlan::validate_sort_by(id, value)?;
            let kind = ExprPlan::inferred_result_kind(value);
            if kind.is_some_and(|kind| kind != ResultKind::Text && kind != ResultKind::Collection) {
                return Err(ExprError::OperatorField {
                    operator: id.name(),
                    field: field.to_string(),
                    issue: "must be a path or an array of path entries",
                });
            }
            return Ok(());
        }
        let Some(expected) = descriptor
            .fields
            .iter()
            .find(|descriptor| descriptor.name == field)
            .map(|descriptor| descriptor.kind)
        else {
            return Ok(());
        };
        if expected != ResultKind::Any
            && ExprPlan::inferred_result_kind(value).is_some_and(|kind| kind != expected)
        {
            return Err(ExprError::OperatorField {
                operator: id.name(),
                field: field.to_string(),
                issue: match expected {
                    ResultKind::Boolean => "must be a boolean",
                    ResultKind::Number => "must be a number",
                    ResultKind::Text => "must be a string",
                    ResultKind::Collection => "must be an array",
                    ResultKind::Object => "must be an object",
                    ResultKind::Any => "has an invalid type",
                },
            });
        }
        OperatorEvaluator::validate_zone_field(id, field, value)?;
        Ok(())
    }

    fn validate_sort_by(id: OperatorId, value: &Value) -> Result<(), ExprError> {
        let operator = id.name();
        let validate_path = |path: &str, field: String| {
            PathSegments::validate_segments(path).map_err(|_| ExprError::OperatorField {
                operator,
                field,
                issue: "contains an invalid path",
            })
        };
        if let Some(path) = value.as_str() {
            return validate_path(path, "by".to_string());
        }
        let entries = value.as_array().ok_or(ExprError::OperatorField {
            operator,
            field: "by".to_string(),
            issue: "must be a path or an array of path entries",
        })?;
        for entry in entries {
            let fields = entry.as_object().ok_or(ExprError::OperatorField {
                operator,
                field: "by".to_string(),
                issue: "entries must be objects",
            })?;
            for field in fields.keys() {
                if !["path", "order", "nulls"].contains(&field.as_str()) {
                    return Err(ExprError::OperatorField {
                        operator,
                        field: field.clone(),
                        issue: "is not declared in a sort path entry",
                    });
                }
            }
            let path =
                fields
                    .get("path")
                    .and_then(Value::as_str)
                    .ok_or(ExprError::OperatorField {
                        operator,
                        field: "by.path".to_string(),
                        issue: "must be a string",
                    })?;
            validate_path(path, "by.path".to_string())?;
            for field in ["order", "nulls"] {
                if let Some(value) = fields.get(field) {
                    ExprPlan::validate_sort_order(value, &format!("by.{field}"))?;
                }
            }
        }
        Ok(())
    }

    fn validate_sort_order(value: &Value, field: &str) -> Result<(), ExprError> {
        let values = if field.ends_with("nulls") {
            ["FIRST", "LAST"]
        } else {
            ["ASC", "DESC"]
        };
        if value.as_str().is_some_and(|value| {
            values
                .iter()
                .any(|expected| value.eq_ignore_ascii_case(expected))
        }) {
            return Ok(());
        }
        let issue = if field.ends_with("nulls") {
            "must be FIRST or LAST"
        } else {
            "must be ASC or DESC"
        };
        Err(ExprError::OperatorField {
            operator: "$sort",
            field: field.to_string(),
            issue,
        })
    }

    fn inferred_result_kind(value: &Value) -> Option<ResultKind> {
        match value {
            Value::Null => None,
            Value::Bool(_) => Some(ResultKind::Boolean),
            Value::Number(_) => Some(ResultKind::Number),
            Value::String(text) if text.trim_start().starts_with('@') => None,
            Value::String(_) => Some(ResultKind::Text),
            Value::Array(_) => Some(ResultKind::Collection),
            Value::Object(map) if map.len() == 1 => {
                match map
                    .keys()
                    .next()
                    .and_then(|key| OperatorCatalog::lookup(key.as_str()))
                {
                    Some(descriptor) => {
                        (descriptor.result != ResultKind::Any).then_some(descriptor.result)
                    }
                    None => Some(ResultKind::Object),
                }
            }
            Value::Object(_) => Some(ResultKind::Object),
        }
    }

    #[cfg(feature = "decimal")]
    fn compile_decimal_node(argument: &Value, depth: usize) -> Result<PlanNode, ExprError> {
        let spec = DecimalSpec::parse(argument)?;
        let program = spec.compile()?;
        let mut variables = Vec::with_capacity(program.variables().len());
        for name in program.variables() {
            let raw = spec
                .variables()
                .and_then(|variables| variables.get(name))
                .ok_or_else(|| decimal_error("syntax error"))?;
            variables.push(ExprPlan::compile_node(raw, depth + 1)?);
        }
        Ok(PlanNode::Decimal { program, variables })
    }

    fn compile_reference(raw: &str) -> Result<CompiledReference, ExprError> {
        let raw = raw.trim().to_string();
        if !raw.starts_with('@') {
            return Err(ExprError::msg("reference must start with @"));
        }

        let parsed = AtReference::parse(&raw).map_err(ExprError::from)?;
        let json_path = parsed.json_path.as_deref().unwrap_or("");
        let source = match parsed.kind {
            ReferenceKind::Event => ReferenceSource::Event(OwnedPath::parse(json_path)?),
            ReferenceKind::Error => ReferenceSource::Error(OwnedPath::parse(json_path)?),
            ReferenceKind::Context => ReferenceSource::Context(OwnedPath::parse(json_path)?),
            ReferenceKind::Variables => {
                let path = (!json_path.is_empty())
                    .then(|| OwnedPath::parse(json_path))
                    .transpose()?;
                ReferenceSource::Variables(path)
            }
            ReferenceKind::Config => {
                let path = (!json_path.is_empty())
                    .then(|| OwnedPath::parse(json_path))
                    .transpose()?;
                ReferenceSource::Config(path)
            }
            ReferenceKind::Consts => {
                let path = (!json_path.is_empty())
                    .then(|| OwnedPath::parse(json_path))
                    .transpose()?;
                ReferenceSource::Consts(path)
            }
            ReferenceKind::Secret => ReferenceSource::Secret(
                parsed
                    .secret_key
                    .ok_or_else(|| ExprError::msg("secret reference is missing its key"))?
                    .to_string(),
            ),
            ReferenceKind::NodeOutput => ReferenceSource::NodeOutput {
                node: parsed
                    .node
                    .ok_or_else(|| ExprError::msg("node reference is missing its node"))?
                    .to_string(),
                path: OwnedPath::parse(json_path)?,
            },
            ReferenceKind::NodeError => ReferenceSource::NodeError {
                node: parsed
                    .node
                    .ok_or_else(|| ExprError::msg("node reference is missing its node"))?
                    .to_string(),
                path: OwnedPath::parse(json_path)?,
            },
            ReferenceKind::NodeStatus => ReferenceSource::NodeStatus(
                parsed
                    .node
                    .ok_or_else(|| ExprError::msg("node reference is missing its node"))?
                    .to_string(),
            ),
            ReferenceKind::NodeCache => ReferenceSource::NodeCache {
                node: parsed
                    .node
                    .ok_or_else(|| ExprError::msg("node cache reference is missing its node"))?
                    .to_string(),
                path: (!json_path.is_empty())
                    .then(|| OwnedPath::parse(json_path))
                    .transpose()?,
            },
            ReferenceKind::Execution => ReferenceSource::Execution(
                json_path
                    .strip_prefix("$.")
                    .unwrap_or(json_path)
                    .to_string(),
            ),
            ReferenceKind::Item => {
                let path = (!json_path.is_empty())
                    .then(|| OwnedPath::parse(json_path))
                    .transpose()?;
                ReferenceSource::Item(path)
            }
            ReferenceKind::Accumulator => {
                let path = (!json_path.is_empty())
                    .then(|| OwnedPath::parse(json_path))
                    .transpose()?;
                ReferenceSource::Accumulator(path)
            }
            ReferenceKind::Outcome => ReferenceSource::Outcome(OwnedPath::parse(json_path)?),
        };
        Ok(CompiledReference { source })
    }

    fn lookup_namespace<'ctx>(
        map: &'ctx JsonMap,
        path: Option<&OwnedPath>,
    ) -> Result<Cow<'ctx, Value>, ExprError> {
        match path {
            None => Ok(Cow::Owned(Value::Object(map.clone()))),
            Some(path) => path.lookup_map(map).map(Cow::Borrowed),
        }
    }

    fn resolve_missing_reference<'ctx>(
        result: Result<Cow<'ctx, Value>, ExprError>,
        environment: &Env<'_>,
    ) -> Result<Cow<'ctx, Value>, ExprError> {
        match result {
            Err(ExprError::MissingPathKey { .. } | ExprError::MissingPathIndex { .. })
                if environment.strict_null_comparisons =>
            {
                Ok(Cow::Owned(Value::Null))
            }
            other => other,
        }
    }

    fn execution_value(field: &str, environment: &Env<'_>) -> Result<Value, ExprError> {
        let execution = environment.execution;
        Ok(match field {
            "id" | "executionId" | "execution_id" => {
                Value::String(execution.execution.execution_id.to_string())
            }
            "invocationId" | "invocation_id" => Value::String(execution.invocation_id.clone()),
            "workflowId" | "workflow_id" => Value::String(execution.workflow_id.clone()),
            "version" => Value::String(execution.version.clone()),
            "namespace" => Value::String(execution.namespace.clone()),
            "environment" => Value::String(execution.environment.clone()),
            "startedAt" | "started_at" => execution
                .started_at
                .map_or(Value::Null, |value| Value::String(value.to_rfc3339())),
            "now" => execution
                .now
                .map_or(Value::Null, |value| Value::String(value.to_rfc3339())),
            "attempt" => Value::Number(execution.attempt.into()),
            "cacheGeneration" | "cache_generation" => {
                Value::Number(environment.cache_generation.into())
            }
            _other => {
                return Err(ExprError::msg(format!(
                    "unsupported execution reference \"{other}\"",
                    other = "<redacted>"
                )));
            }
        })
    }
}

#[cfg(test)]
#[path = "durable_tests.rs"]
mod tests;
