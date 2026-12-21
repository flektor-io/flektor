use std::sync::Arc;

use crate::Workflow;
use chrono::Duration;
use flektor_contracts::domain::workflow::{
    MigrationBlocker, MigrationMap, MigrationPlan, MigrationPlanStatus, MigrationVersionDigest,
};
use flektor_contracts::domain::{
    state::{ExecutionPins, ExecutionView},
    utils::Version,
    workflow::WorkflowDocument,
    workflow::WorkflowProgram,
    workflow::WorkflowRegistration,
    workflow::WorkflowStatus,
    workflow::{DefinitionArtifact, DefinitionLifecycle, DefinitionProvenance},
};
use flektor_contracts::ports::{ExecutionEvent, Registry};
use flektor_core::application::operators::BuiltinOperators;
use flektor_core::application::semantic::AuthoringConverter;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

const REPLAY_EXPORT_FORMAT: &str = "flektor.replay-export/v1";
const MAX_REPLAY_EXPORT_BYTES: usize = 4_194_304;

/// A locally parsed workflow document and its proposed registry version.
#[derive(Clone)]
#[non_exhaustive]
pub struct ReplayCheckTarget {
    workflow: Workflow,
    version: String,
    migration_map: Option<MigrationMap>,
}

impl ReplayCheckTarget {
    /// Creates a replay check against a local workflow and proposed version.
    pub fn new(workflow: Workflow, version: impl Into<String>) -> Self {
        Self {
            workflow,
            version: version.into(),
            migration_map: None,
        }
    }

    /// Supplies the migration map used to compare source and target histories.
    pub fn migration_map(mut self, migration_map: MigrationMap) -> Self {
        self.migration_map = Some(migration_map);
        self
    }
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Diagnostic comparison of a replay export with its target workflow.
pub struct ReplayCheckResult {
    /// Version digest resolved from the replay source workflow.
    pub source: MigrationVersionDigest,
    /// Version digest selected for the target workflow.
    pub target: MigrationVersionDigest,
    /// Compatibility classification for the replay and target.
    pub class: MigrationPlanStatus,
    /// Reasons the target cannot safely accept the replay history.
    pub blockers: Vec<MigrationBlocker>,
    /// Number of replay events included in the comparison.
    pub checked_events: usize,
    /// External target pins require Host registry and policy resolution.
    pub target_pins_resolved: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Error)]
#[non_exhaustive]
/// Failure to parse or compare a replay export.
pub enum ReplayCheckError {
    /// The replay export does not match the supported format.
    #[error("replay export is invalid")]
    InvalidExport,
    /// The replay export omits events required for a complete comparison.
    #[error("replay export history is incomplete")]
    IncompleteHistory,
    /// The proposed target workflow is invalid.
    #[error("target workflow is invalid")]
    InvalidTarget,
    /// A migration plan could not be built from the replay and target.
    #[error("migration plan cannot be built from this replay")]
    MigrationUnavailable,
}

impl ReplayCheckError {
    /// Returns the stable machine-readable error code.
    pub const fn code(self) -> &'static str {
        match self {
            Self::InvalidExport => "REPLAY_EXPORT_INVALID",
            Self::IncompleteHistory => "REPLAY_HISTORY_INCOMPLETE",
            Self::InvalidTarget => "REPLAY_TARGET_INVALID",
            Self::MigrationUnavailable => "MIGRATION_NOT_AVAILABLE",
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReplayArtifact {
    format: String,
    source_workflow: Value,
    execution: Value,
    events: Vec<ExecutionEvent>,
}

/// Checks a versioned replay export against a new workflow without connecting to a Host.
///
/// The migration plan is diagnostic only. It is never returned as an applicable live plan.
pub fn check_replay(
    export: &Value,
    target: &ReplayCheckTarget,
) -> Result<ReplayCheckResult, ReplayCheckError> {
    let (artifact_value, history_complete) = replay_payload(export)?;
    if !history_complete {
        return Err(ReplayCheckError::IncompleteHistory);
    }
    let encoded =
        serde_json::to_vec(&artifact_value).map_err(|_| ReplayCheckError::InvalidExport)?;
    if encoded.len() > MAX_REPLAY_EXPORT_BYTES {
        return Err(ReplayCheckError::InvalidExport);
    }
    let artifact: ReplayArtifact =
        serde_json::from_value(artifact_value).map_err(|_| ReplayCheckError::InvalidExport)?;
    if artifact.format != REPLAY_EXPORT_FORMAT {
        return Err(ReplayCheckError::InvalidExport);
    }

    let source_workflow_json = serde_json::to_string(&artifact.source_workflow)
        .map_err(|_| ReplayCheckError::InvalidExport)?;
    let source_workflow = WorkflowDocument::from_json_str(&source_workflow_json)
        .map_err(|_| ReplayCheckError::InvalidExport)?;
    let mut execution: ExecutionView =
        serde_json::from_value(artifact.execution).map_err(|_| ReplayCheckError::InvalidExport)?;
    if execution.definition_hash.is_empty() || execution.revision < 0 {
        return Err(ReplayCheckError::InvalidExport);
    }
    execution.definition = Arc::new(source_workflow.clone());
    let source_binding = execution
        .pins
        .definition
        .as_ref()
        .ok_or(ReplayCheckError::InvalidExport)?;
    if source_binding.definition_id != source_workflow.workflow.id {
        return Err(ReplayCheckError::InvalidExport);
    }
    validate_events(&artifact.events, &execution)?;

    let target_definition = AuthoringConverter::convert(target.workflow.workflow())
        .map_err(|_| ReplayCheckError::InvalidTarget)?;
    let parsed_version =
        Version::parse(&target.version).map_err(|_| ReplayCheckError::InvalidTarget)?;
    let target_scope = source_binding.scope.clone();
    let target_registration = WorkflowRegistration {
        scope: target_scope,
        definition_id: target_definition.workflow.id.clone(),
        version: parsed_version,
        version_tag: None,
        source_ref: None,
        artifact: DefinitionArtifact::from_workflow_document(
            &target_definition,
            DefinitionProvenance::local(),
        ),
        lifecycle: DefinitionLifecycle::Validated,
        program: WorkflowProgram::Graph {
            document: target_definition.clone(),
        },
        invocation_triggers: Vec::new(),
        migration_map: target.migration_map.clone(),
    };
    // MigrationPlan is restricted to active executions. This copy is used only to classify the
    // terminal replay snapshot; the API returns a summary and never allows applying the plan.
    let mut planning_view = execution;
    planning_view.status = WorkflowStatus::Running;
    let mut plan = MigrationPlan::build(
        &planning_view,
        &target_registration,
        &[],
        None,
        chrono::Utc::now(),
        Duration::seconds(60),
    )
    .map_err(|_| ReplayCheckError::MigrationUnavailable)?;
    let target_pins_resolved = !has_external_target_requirements(&target_definition)?;
    let mut target_pins: ExecutionPins = planning_view.pins.clone();
    target_pins.definition = Some(
        target_registration
            .binding()
            .map_err(|_| ReplayCheckError::InvalidTarget)?,
    );
    target_pins.definition_provenance = Some(target_registration.artifact.provenance.clone());
    let mut pin_blockers = Vec::new();
    if !target_pins_resolved {
        pin_blockers.push(MigrationBlocker {
            code: "target_pins_unresolved".into(),
            node: None,
            unblocks_at: None,
            explanation: "External target pins require Host registry and policy resolution.".into(),
        });
    }
    plan = plan
        .with_target_pins(target_pins, pin_blockers)
        .map_err(|_| ReplayCheckError::MigrationUnavailable)?;

    Ok(ReplayCheckResult {
        source: plan.source,
        target: plan.target,
        class: plan.class,
        blockers: plan.blockers,
        checked_events: artifact.events.len(),
        target_pins_resolved,
    })
}

fn replay_payload(export: &Value) -> Result<(Value, bool), ReplayCheckError> {
    if let Some(replay) = export.get("replay") {
        let complete = export
            .get("historyComplete")
            .and_then(Value::as_bool)
            .ok_or(ReplayCheckError::InvalidExport)?;
        return Ok((replay.clone(), complete));
    }
    if let Some(replay_json) = export.get("replayJson").and_then(Value::as_str) {
        let complete = export
            .get("historyComplete")
            .and_then(Value::as_bool)
            .ok_or(ReplayCheckError::InvalidExport)?;
        let replay =
            serde_json::from_str(replay_json).map_err(|_| ReplayCheckError::InvalidExport)?;
        return Ok((replay, complete));
    }
    let complete = export
        .get("historyComplete")
        .and_then(Value::as_bool)
        .ok_or(ReplayCheckError::InvalidExport)?;
    Ok((export.clone(), complete))
}

fn validate_events(
    events: &[ExecutionEvent],
    execution: &ExecutionView,
) -> Result<(), ReplayCheckError> {
    let mut previous_sequence = None;
    for event in events {
        if event.execution != execution.execution
            || event.after.execution != execution.execution
            || event.revision != event.after.revision
            || previous_sequence.is_some_and(|previous| event.sequence != previous + 1)
        {
            return Err(ReplayCheckError::InvalidExport);
        }
        previous_sequence = Some(event.sequence);
    }
    if events
        .last()
        .is_some_and(|event| event.after.revision != execution.revision)
    {
        return Err(ReplayCheckError::InvalidExport);
    }
    Ok(())
}

fn has_external_target_requirements(document: &WorkflowDocument) -> Result<bool, ReplayCheckError> {
    if !document.tools.is_empty() || document.workflow.runtime_profile.is_some() {
        return Ok(true);
    }
    let builtins =
        BuiltinOperators::with_builtins().map_err(|_| ReplayCheckError::InvalidTarget)?;
    let registry = builtins.as_operator_registry();
    Ok(document.nodes.iter().any(|node| {
        let kind = node.operation.execution_kind();
        registry.descriptor_for(&kind).is_none()
    }))
}

#[cfg(test)]
mod tests {
    use super::{REPLAY_EXPORT_FORMAT, ReplayCheckError, ReplayCheckTarget, check_replay};
    use crate::Workflow;
    use crate::testing::TestSession;
    use chrono::Utc;
    use flektor_contracts::domain::context::ProfileSelector;
    use flektor_contracts::domain::utils::EVENT_SCHEMA_VERSION;
    use flektor_contracts::domain::workflow::{
        MIGRATION_MAP_FORMAT, MigrationDataMapping, MigrationMap, MigrationNodeMapping,
        MigrationPlanStatus,
    };
    use flektor_contracts::domain::{
        context::ProductScope,
        utils::Version,
        workflow::{DefinitionArtifact, DefinitionProvenance, ExecutionBinding},
    };
    use flektor_contracts::ports::ExecutionEvent;
    use serde_json::{Value, json};
    use std::sync::Arc;

    fn workflow(id: &str) -> Workflow {
        workflow_with_delay(id, "finish", 0)
    }

    fn workflow_with_delay(id: &str, node_id: &str, duration_ms: u64) -> Workflow {
        let mut builder = Workflow::create(id);
        builder.event("test.started", json!({"type": "object"}));
        let finish = builder.delay(node_id, duration_ms);
        builder.entry([finish]);
        builder.build().expect("workflow builds")
    }

    fn workflow_waiting_for_event(id: &str, timeout_ms: u64) -> Workflow {
        let mut builder = Workflow::create(id);
        builder.event("test.started", json!({"type": "object"}));
        let wait = builder.wait_for("wait", "test.started", "orderId", timeout_ms);
        builder.entry([wait]);
        builder.build().expect("waiting workflow builds")
    }

    async fn replay_export(workflow: Workflow) -> Value {
        let session = TestSession::builder().build().await.expect("session");
        let registration = session.register(workflow).await.expect("registration");
        let execution = session
            .start(&registration, Default::default())
            .await
            .expect("execution");
        session.run_until_idle().await.expect("execution advances");
        let mut view = execution.snapshot().await.expect("execution snapshot");
        let source_scope =
            ProductScope::new("offline", "replay-check", "local").expect("source scope");
        let source_artifact = DefinitionArtifact::from_workflow_document(
            &view.definition,
            DefinitionProvenance::local(),
        );
        view.pins.definition = Some(
            ExecutionBinding::new(
                source_scope,
                view.definition.workflow.id.clone(),
                Version::init(),
                source_artifact.digest.clone(),
            )
            .expect("source binding"),
        );
        view.pins.definition_provenance = Some(DefinitionProvenance::local());
        let event = ExecutionEvent {
            event_schema_version: EVENT_SCHEMA_VERSION,
            sequence: 1,
            transition_id: "transition-1".into(),
            execution: view.execution.clone(),
            generation: view.generation,
            revision: view.revision,
            kind: "execution_finished".into(),
            at: Utc::now(),
            before: None,
            after: Arc::new(view.clone()),
            cause: None,
            error: None,
            migration: None,
        };
        json!({
            "historyComplete": true,
            "replay": {
                "format": REPLAY_EXPORT_FORMAT,
                "sourceWorkflow": view.definition,
                "execution": view,
                "events": [event],
            },
        })
    }

    #[tokio::test]
    async fn replay_check_uses_migration_analysis_and_rejects_incomplete_history() {
        // Arrange
        let export = replay_export(workflow("replay-check")).await;
        let mut incomplete = export.clone();
        incomplete["historyComplete"] = Value::Bool(false);
        let target = ReplayCheckTarget::new(workflow("replay-check"), "2.0.0");

        // Act
        let result = check_replay(&export, &target).expect("replay is checked");
        let incomplete_result = check_replay(&incomplete, &target);

        // Assert
        assert_eq!(result.class.as_str(), "compatible");
        assert!(result.blockers.is_empty());
        assert_eq!(result.checked_events, 1);
        assert!(result.target_pins_resolved);
        assert!(matches!(
            incomplete_result,
            Err(ReplayCheckError::IncompleteHistory)
        ));
    }

    #[test]
    fn replay_check_rejects_unknown_formats() {
        // Arrange
        let workflow = workflow("target");
        let target = ReplayCheckTarget::new(workflow, "2.0.0");
        let export: Value = json!({
            "historyComplete": true,
            "replay": {
                "format": "unknown/v1",
                "sourceWorkflow": {},
                "execution": {},
                "events": []
            }
        });

        // Act
        let result = check_replay(&export, &target);

        // Assert
        assert!(matches!(result, Err(ReplayCheckError::InvalidExport)));
    }

    #[tokio::test]
    async fn replay_check_classifies_transforms_and_all_replay_blockers() {
        // Arrange
        let export = replay_export(workflow("replay-check")).await;
        let node_mapping = MigrationMap {
            format: MIGRATION_MAP_FORMAT.into(),
            nodes: vec![MigrationNodeMapping {
                from: "finish".into(),
                to: "finish-v2".into(),
            }],
            data: Vec::new(),
            defaults: Vec::new(),
        };
        let mapped_target =
            ReplayCheckTarget::new(workflow_with_delay("replay-check", "finish-v2", 0), "2.0.0")
                .migration_map(node_mapping);

        // Act
        let transformed = check_replay(&export, &mapped_target).expect("mapped replay is checked");
        let changed = check_replay(
            &export,
            &ReplayCheckTarget::new(workflow_with_delay("replay-check", "finish", 1), "2.0.0"),
        )
        .expect("changed replay is checked");
        let mut schema_builder = Workflow::create("replay-check");
        schema_builder.event("test.started", json!({"type": "object"}));
        schema_builder
            .input_schema(json!({"type": "object", "properties": {"new": {"type": "string"}}}));
        let finish = schema_builder.delay("finish", 0);
        schema_builder.entry([finish]);
        let schema_target = schema_builder.build().expect("schema target builds");
        let schema_changed = check_replay(&export, &ReplayCheckTarget::new(schema_target, "2.0.0"))
            .expect("schema replay is checked");
        let missing_value_map = MigrationMap {
            format: MIGRATION_MAP_FORMAT.into(),
            nodes: Vec::new(),
            data: vec![MigrationDataMapping {
                from: "/missing".into(),
                to: "/new".into(),
            }],
            defaults: Vec::new(),
        };
        let missing_value = check_replay(
            &export,
            &ReplayCheckTarget::new(workflow("replay-check"), "2.0.0")
                .migration_map(missing_value_map),
        )
        .expect("migration requirements are checked");
        let mut profile_builder = Workflow::create("replay-check");
        profile_builder.event("test.started", json!({"type": "object"}));
        profile_builder.runtime_profile(ProfileSelector::new("external-profile"));
        let finish = profile_builder.delay("finish", 0);
        profile_builder.entry([finish]);
        let profile_target = profile_builder.build().expect("profile target builds");
        let unresolved_pins =
            check_replay(&export, &ReplayCheckTarget::new(profile_target, "2.0.0"))
                .expect("unresolved pins are classified");
        let waiting_export = replay_export(workflow_waiting_for_event("replay-wait", 60_000)).await;
        let wait_target = workflow_waiting_for_event("replay-wait", 30_000);
        let wait_not_preserved = check_replay(
            &waiting_export,
            &ReplayCheckTarget::new(wait_target, "2.0.0"),
        )
        .expect("changed wait is classified");

        // Assert
        assert_eq!(transformed.class, MigrationPlanStatus::RequiresTransform);
        assert!(transformed.blockers.is_empty());
        assert_eq!(changed.class, MigrationPlanStatus::Blocked);
        assert_eq!(changed.blockers[0].code, "completed_node_changed");
        assert_eq!(schema_changed.blockers[0].code, "data_schema_changed");
        assert_eq!(missing_value.blockers[0].code, "required_value");
        assert_eq!(unresolved_pins.blockers[0].code, "target_pins_unresolved");
        assert_eq!(wait_not_preserved.blockers[0].code, "wait_not_preserved");
    }
}
