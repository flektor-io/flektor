use crate::application::plan::SkippedNode;
use crate::domain::utils::JsonMap;

use crate::local::runner::{
    Arc, Clock, NodeContext, PlannedWorkflow, Planner, Runner, ScheduledNode, SchemaMode,
    SystemClock, TestIdGen, WorkflowCompiler, WorkflowDocument,
};

use crate::application::validate::WorkflowDocumentIntoValidatedExt;
use crate::domain::error::{CoreError, ErrorPhase, StructuredError};
use crate::domain::workflow::SchemaViolation;

pub(super) struct PreparedLocalRun {
    pub(super) compiled: Arc<PlannedWorkflow>,
    pub(super) event: JsonMap,
    pub(super) mode: SchemaMode,
    pub(super) clock: Arc<dyn Clock>,
    pub(super) execution_id: String,
    pub(super) planner: Planner,
    pub(super) initial: Vec<ScheduledNode>,
    pub(super) initial_skips: Vec<SkippedNode>,
    pub(super) has_init_hook: bool,
}

pub(super) fn prepare_local_run(
    runner: &Runner,
    definition: &WorkflowDocument,
    event: JsonMap,
    workflow_context: &JsonMap,
    context: &NodeContext,
) -> Result<PreparedLocalRun, CoreError> {
    let registry = runner
        .registry
        .as_deref()
        .ok_or_else(|| CoreError::Message {
            message: "local runner registry is required".into(),
        })?;
    let validated = definition
        .clone()
        .into_validated(registry.as_operator_registry())
        .map_err(|report| CoreError::Validation(Box::new(report)))?;
    let compiled = WorkflowCompiler::global()
        .get_or_compile(&validated)
        .map_err(|error| CoreError::Message {
            message: error.to_string(),
        })?;
    let mode = schema_mode(&context.execution.metadata);
    let event = if let Some(validator) = validated.input_validator() {
        let canonical = validator
            .coerce_and_validate_with_mode(&serde_json::Value::Object(event), mode)
            .map_err(|error| invalid_input_error(&error))?;
        canonical.as_object().cloned().ok_or_else(|| {
            invalid_input_error(&SchemaViolation {
                pointer: String::new(),
                rule: "type",
                detail: "workflow input must be an object".into(),
            })
        })?
    } else {
        event
    };
    let id_gen = runner
        .id_gen
        .clone()
        .unwrap_or_else(|| Arc::new(TestIdGen::default()));
    let clock = runner
        .clock
        .clone()
        .unwrap_or_else(|| Arc::new(SystemClock));
    let execution_id = id_gen.new_id();
    let mut planner = runner.new_planner(definition, event.clone(), workflow_context.clone())?;
    planner.set_execution_context(context.execution.clone());
    let initial = planner.initial_scheduled();
    let initial_skips = planner.take_skipped_events();
    if let Some(err) = planner.last_error() {
        return Err(CoreError::Message {
            message: err.to_string(),
        });
    }
    if initial.is_empty() && initial_skips.is_empty() {
        return Err(CoreError::Message {
            message: "workflow has no entry node scheduled".into(),
        });
    }
    let has_init_hook = definition.hooks.init.is_some();
    Ok(PreparedLocalRun {
        compiled,
        event,
        mode,
        clock,
        execution_id,
        planner,
        initial,
        initial_skips,
        has_init_hook,
    })
}

pub(super) fn schema_mode(metadata: &JsonMap) -> SchemaMode {
    match metadata
        .get("schemaMode")
        .and_then(serde_json::Value::as_str)
        .map(str::to_ascii_lowercase)
        .as_deref()
    {
        Some("enforce") => SchemaMode::Enforce,
        _ => SchemaMode::Observe,
    }
}

pub(crate) fn invalid_input_error(violation: &SchemaViolation) -> CoreError {
    let mut error = StructuredError::new(
        "INVALID_INPUT",
        format!(
            "input schema violation at {}: {}",
            if violation.pointer.is_empty() {
                "/"
            } else {
                violation.pointer.as_str()
            },
            violation.rule
        ),
    );
    error.phase = Some(ErrorPhase::InputResolution);
    error.retryable = Some(false);
    error.terminal = Some(false);
    error.details = vec![serde_json::json!({
        "pointer": violation.pointer,
        "rule": violation.rule,
        "detail": violation.detail,
    })];
    error.into_error()
}
