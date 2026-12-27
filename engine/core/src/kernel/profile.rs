use std::collections::BTreeMap;
use std::str::from_utf8 as StrFromUtf8;
use std::sync::Arc;

use crate::application::operators::BuiltinOperators;
use crate::application::validate::{ValidatedDocument, WorkflowDocumentIntoValidatedExt};
use crate::expressions::{AtReference, ReferenceKind};
use crate::expressions::{FunctionFailure, FunctionRegistry, FunctionResolver};
use flektor_contracts::domain::node::OnFailure;
use flektor_contracts::domain::utils::{JsonMap, MAX_DOCUMENT_BYTES};
use flektor_contracts::domain::workflow::{
    CompletionPolicy, SchemaLimits, SchemaValidator, WorkflowDocument, WorkflowFunction,
};
use flektor_contracts::ports::{CatalogEntry, ImplementationState, OperatorDescriptor};
use serde_json::Value;

use crate::kernel::KernelError;

pub(crate) const PROFILE_ID: &str = "kernel.v1";
pub(crate) const PURE_OPERATIONS: [&str; 5] = ["MAPPING", "MATCH", "SET", "ASSERT", "END"];
pub(crate) const MAX_EXPRESSION_DEPTH: usize = 64;
pub(crate) const MAX_EXPRESSION_OUTPUT_BYTES: usize = 1024 * 1024;

/// The versioned feature allowlist and external operation catalog for a kernel definition.
#[derive(Clone, Debug)]
pub struct KernelProfile {
    operations: BTreeMap<String, OperatorDescriptor>,
    functions: FunctionRegistry,
}

impl Default for KernelProfile {
    fn default() -> Self {
        Self {
            operations: BTreeMap::new(),
            functions: FunctionRegistry::default().without_call_timeout(),
        }
    }
}

impl KernelProfile {
    /// Returns the initial `kernel.v1` profile with no external operations registered.
    pub fn v1() -> Self {
        Self::default()
    }

    /// Adds an operation descriptor to the allowed catalog for this profile.
    pub fn with_operation(mut self, descriptor: OperatorDescriptor) -> Self {
        let name = OperatorDescriptor::normalize_kind(&descriptor.kind).to_ascii_uppercase();
        self.operations.insert(name, descriptor);
        self
    }

    /// Adds one synchronous, pure application function to the kernel profile.
    pub fn with_function(
        mut self,
        name: impl Into<String>,
        version: impl Into<String>,
        args: u8,
        handler: impl Fn(&[Value]) -> Result<Value, FunctionFailure> + Send + Sync + 'static,
    ) -> Result<Self, KernelError> {
        self.functions
            .register(
                WorkflowFunction {
                    name: name.into(),
                    version: version.into(),
                    args,
                    args_schema: None,
                    result_schema: None,
                },
                handler,
            )
            .map_err(|_| KernelError::FunctionRegistrationInvalid)?;
        Ok(self)
    }

    /// Returns the declarations registered in this profile for offline validation.
    pub fn functions(&self) -> Vec<WorkflowFunction> {
        self.functions.declarations()
    }

    /// Returns the profile identifier used by contract and conformance reports.
    pub fn id(&self) -> &'static str {
        PROFILE_ID
    }
}

/// Validated and reusable workflow definition accepted by `kernel.v1`.
#[derive(Clone)]
pub struct KernelDefinition {
    pub(crate) validated: Arc<ValidatedDocument>,
    pub(crate) operation_schemas: BTreeMap<String, OperationSchema>,
    pub(crate) event_schema: Option<SchemaValidator>,
    pub(crate) workflow_output_schema: Option<SchemaValidator>,
    pub(crate) function_resolver: FunctionRegistry,
}

#[derive(Clone)]
pub(crate) struct OperationSchema {
    pub(crate) input: Option<SchemaValidator>,
    pub(crate) output: Option<SchemaValidator>,
}

impl KernelDefinition {
    /// Parses and validates JSON bytes against the selected kernel profile.
    pub fn compile(document: &[u8], profile: &KernelProfile) -> Result<Self, KernelError> {
        if document.len() > MAX_DOCUMENT_BYTES {
            return Err(KernelError::LimitExceeded("definitionBytes"));
        }
        let source = StrFromUtf8(document).map_err(|_| KernelError::InvalidDefinition)?;
        let document =
            WorkflowDocument::from_json_str(source).map_err(|_| KernelError::InvalidDefinition)?;
        validate_profile(&document, profile)?;
        for declaration in &document.functions {
            if !profile.functions.supports(declaration) {
                return Err(KernelError::FunctionUnregistered);
            }
        }

        let registry =
            BuiltinOperators::with_builtins().map_err(|_| KernelError::CatalogInvalid)?;
        let mut operation_schemas = BTreeMap::new();
        for (kind, descriptor) in &profile.operations {
            registry
                .register_catalog(CatalogEntry::new(
                    descriptor.clone(),
                    ImplementationState::Installed,
                ))
                .map_err(|_| KernelError::CatalogInvalid)?;
            operation_schemas.insert(
                kind.clone(),
                OperationSchema {
                    input: compile_schema(&descriptor.config_schema)?,
                    output: compile_schema(&descriptor.output_schema)?,
                },
            );
        }
        let validated = document.into_validated(&registry).map_err(|report| {
            if report.errors().any(|issue| issue.code == "function_arity") {
                KernelError::FunctionArity
            } else {
                KernelError::InvalidDefinition
            }
        })?;
        let event_schema = validated
            .workflow
            .event_schema
            .as_ref()
            .map(compile_schema)
            .transpose()?
            .flatten();
        let workflow_output_schema = validated
            .workflow
            .output_schema
            .as_ref()
            .map(compile_schema)
            .transpose()?
            .flatten();
        Ok(Self {
            validated: Arc::new(validated),
            operation_schemas,
            event_schema,
            workflow_output_schema,
            function_resolver: profile.functions.clone(),
        })
    }

    /// Returns the canonical definition digest used by the shared planner.
    pub fn definition_hash(&self) -> &str {
        self.validated.definition_hash()
    }

    /// Returns the distinct external operations required by this definition.
    pub fn required_operations(&self) -> Vec<String> {
        let mut operations = self
            .validated
            .nodes
            .iter()
            .map(|node| node.operation.execution_kind().to_ascii_uppercase())
            .filter(|kind| !is_pure_operation(kind))
            .collect::<Vec<_>>();
        operations.sort();
        operations.dedup();
        operations
    }
}

fn compile_schema(schema: &JsonMap) -> Result<Option<SchemaValidator>, KernelError> {
    if schema.is_empty() {
        return Ok(None);
    }
    SchemaValidator::compile(schema, SchemaLimits::default())
        .map(Some)
        .map_err(|_| KernelError::CatalogInvalid)
}

fn validate_profile(
    document: &WorkflowDocument,
    profile: &KernelProfile,
) -> Result<(), KernelError> {
    let workflow = &document.workflow;
    for (unsupported, path, reason) in [
        (
            workflow.timeout_ms.is_some(),
            "workflow.timeoutMs",
            "workflow timeouts are outside kernel.v1",
        ),
        (
            !workflow.retry_profiles.is_empty(),
            "workflow.retryProfiles",
            "workflow retries are outside kernel.v1",
        ),
        (
            workflow.runtime_profile.is_some(),
            "workflow.runtimeProfile",
            "Host runtime profiles are outside kernel.v1",
        ),
        (
            workflow.store_policy.is_some(),
            "workflow.storePolicy",
            "durable storage policy is outside kernel.v1",
        ),
        (
            workflow.queue.is_some(),
            "workflow.queue",
            "queue scheduling is outside kernel.v1",
        ),
        (
            workflow.event_mapping.is_some(),
            "workflow.eventMapping",
            "the application supplies the already-mapped event",
        ),
        (
            workflow.placement.is_some(),
            "workflow.placement",
            "remote placement is outside kernel.v1",
        ),
        (
            workflow.output_mode.is_some(),
            "workflow.outputMode",
            "workflow output modes are outside kernel.v1",
        ),
        (
            workflow.metrics_policy.is_some(),
            "workflow.metricsPolicy",
            "Host metrics policy is outside kernel.v1",
        ),
        (
            workflow.trace.is_some(),
            "workflow.trace",
            "Host trace policy is outside kernel.v1",
        ),
        (
            workflow.guardrails.is_some(),
            "workflow.guardrails",
            "Host authoring guardrails are outside kernel.v1",
        ),
        (
            workflow.decision_contract.is_some(),
            "workflow.decisionContract",
            "Host decision contracts are outside kernel.v1",
        ),
        (
            workflow.decision_budget_ms.is_some() || workflow.on_budget_exhausted.is_some(),
            "workflow.decisionBudgetMs",
            "Host decision budgets are outside kernel.v1",
        ),
        (
            !workflow.invocation_triggers.is_empty(),
            "workflow.invocationTriggers",
            "Host invocation triggers are outside kernel.v1",
        ),
        (
            workflow.max_fan_out.is_some(),
            "workflow.maxFanOut",
            "Host fan-out budgets are outside kernel.v1",
        ),
        (
            !workflow.sensitive_data.is_empty(),
            "workflow.sensitiveData",
            "kernel.v1 does not capture workflow payloads",
        ),
    ] {
        if unsupported {
            return Err(KernelError::unsupported(path, reason));
        }
    }
    if !document.hooks.is_empty() {
        return Err(KernelError::unsupported(
            "hooks",
            "lifecycle hooks are outside kernel.v1",
        ));
    }
    if !document.defers.is_empty() || !document.handlers.is_empty() {
        return Err(KernelError::unsupported(
            "handlers",
            "durable handlers and defers are outside kernel.v1",
        ));
    }
    if !document.node_templates.is_empty() {
        return Err(KernelError::unsupported(
            "nodeTemplates",
            "node templates are outside kernel.v1",
        ));
    }
    if !document.tools.is_empty() {
        return Err(KernelError::unsupported(
            "tools",
            "Host tool provisioning is outside kernel.v1",
        ));
    }
    if workflow.completion_policy == CompletionPolicy::None {
        return Err(KernelError::unsupported(
            "workflow.completionPolicy",
            "kernel.v1 requires a completion policy that can reach a terminal state",
        ));
    }

    for (index, node) in document.nodes.iter().enumerate() {
        let kind = node.operation.execution_kind().to_ascii_uppercase();
        if !PURE_OPERATIONS.contains(&kind.as_str()) && !profile.operations.contains_key(&kind) {
            return Err(KernelError::unsupported(
                format!("nodes[{index}].operation"),
                "operation is not included in the kernel profile catalog",
            ));
        }
        if node.policies.retries.is_some() || node.policies.timeout.is_some() {
            return Err(KernelError::unsupported(
                format!("nodes[{index}].policies"),
                "node retries and timeouts are outside kernel.v1",
            ));
        }
        let unsupported_policy = node.policies.simulation.is_some()
            || node.policies.compensate_with.is_some()
            || node.policies.cache.is_some()
            || node.policies.circuit_breaker.is_some()
            || node.policies.on_failure == Some(OnFailure::Pause)
            || node.policies.on_skip.is_some()
            || node.policies.repeat.is_some()
            || node.policies.hook_failure.is_some();
        if unsupported_policy || node.cache.is_some() {
            return Err(KernelError::unsupported(
                format!("nodes[{index}].policies"),
                "node policies are outside kernel.v1",
            ));
        }
        if node.metrics.is_some() {
            return Err(KernelError::unsupported(
                format!("nodes[{index}].metrics"),
                "node metrics are outside kernel.v1",
            ));
        }
        if node.cancel_on.is_some()
            || node.flow_control.is_some()
            || node.breakpoint.is_some()
            || node.placement.is_some()
            || node.dispatch.is_some()
            || node.trace.is_some()
            || !node.preconditions.is_empty()
            || !node.with.is_empty()
            || node.template.is_some()
            || node.respond
            || node.acknowledge_duplicate_effects
        {
            return Err(KernelError::unsupported(
                format!("nodes[{index}]"),
                "node controls requiring Host lifecycle are outside kernel.v1",
            ));
        }
        reject_unsupported_references(
            &Value::Object(node.input.clone()),
            &format!("nodes[{index}].input"),
            0,
        )?;
        reject_unsupported_references(
            &Value::Object(node.with.clone()),
            &format!("nodes[{index}].with"),
            0,
        )?;
    }

    for (index, constant) in document.consts.iter().enumerate() {
        reject_unsupported_references(
            &Value::Object(constant.0.clone()),
            &format!("consts[{index}]"),
            0,
        )?;
    }

    for (index, edge) in document.edges.iter().enumerate() {
        if let Some(condition) = &edge.when {
            reject_unsupported_references(
                &Value::Object(condition.clone()),
                &format!("edges[{index}].when"),
                0,
            )?;
        }
    }
    Ok(())
}

fn reject_unsupported_references(
    value: &Value,
    path: &str,
    depth: usize,
) -> Result<(), KernelError> {
    if depth > MAX_EXPRESSION_DEPTH {
        return Err(KernelError::LimitExceeded("expressionDepth"));
    }
    match value {
        Value::String(text) if text.trim_start().starts_with('@') => {
            let reference = AtReference::parse(text)
                .map_err(|_| KernelError::unsupported(path, "expression reference is invalid"))?;
            if matches!(
                reference.kind,
                ReferenceKind::Secret
                    | ReferenceKind::Outcome
                    | ReferenceKind::Item
                    | ReferenceKind::Accumulator
            ) {
                return Err(KernelError::unsupported(
                    path,
                    "secret and lifecycle outcome references are outside kernel.v1",
                ));
            }
            if reference.kind == ReferenceKind::Execution
                && !matches!(
                    reference.json_path.as_deref(),
                    Some("$.id" | "$.executionId")
                )
            {
                return Err(KernelError::unsupported(
                    path,
                    "only @execution.id is available in kernel.v1",
                ));
            }
        }
        Value::Array(values) => {
            for value in values {
                reject_unsupported_references(value, path, depth + 1)?;
            }
        }
        Value::Object(values) => {
            for value in values.values() {
                reject_unsupported_references(value, path, depth + 1)?;
            }
        }
        _ => {}
    }
    Ok(())
}

pub(crate) fn is_pure_operation(kind: &str) -> bool {
    PURE_OPERATIONS.contains(&kind)
}
