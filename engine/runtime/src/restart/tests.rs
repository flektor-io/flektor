use crate::domain::state::NORMALIZED_SCHEMA_VERSION;
use crate::domain::utils::EVENT_SCHEMA_VERSION;

use std::collections::BTreeMap;
use std::sync::Arc;

use chrono::Utc;
use serde_json::json;

use super::boundary::DurableSeed;
use crate::contracts::ports::ExecutionEvent;
use crate::domain::context::{DefinitionHash, ExecutionRef};
use crate::domain::error::CoreError;
use crate::domain::error::RestartRemedy;
use crate::domain::state::STATE_SAGA;
use crate::domain::state::{ExecutionView, NodeState};
use crate::domain::utils::ENGINE_SEMANTICS_VERSION;
use crate::domain::utils::Version;
use crate::domain::workflow::WorkflowDocument;
use crate::domain::workflow::{NodeStatus, WorkflowStatus};
use crate::restart::boundary::{BoundaryFacts, JournalSequence, PrefixRejection, PrefixVerdict};
use crate::restart::{restart_key, validate_prefix};

fn view(status: WorkflowStatus, node_status: NodeStatus) -> ExecutionView {
    let execution = ExecutionRef::new("restart-test", "run-0").expect("valid execution reference");
    ExecutionView {
        schema_version: NORMALIZED_SCHEMA_VERSION,
        engine_semantics: ENGINE_SEMANTICS_VERSION,
        pinned_protocol: None,
        program: None,
        random_seed: Some(7),
        generation: 0,
        execution,
        target: Default::default(),
        definition: Arc::new(WorkflowDocument::default()),
        definition_hash: DefinitionHash::new("same").expect("definition hash"),
        event: Default::default(),
        context: Default::default(),
        config: Default::default(),
        runtime_config_revision: None,
        runtime_config_fingerprint: None,
        feature_decision_catalog_digest: Default::default(),
        feature_decision_snapshot: Default::default(),
        workflow_circuit_admission: None,
        extensions_state: Default::default(),
        workflow_extension_state: Default::default(),
        workflow_extension_journal_changes: Default::default(),
        extension_versions: Default::default(),
        variables: Default::default(),
        state: Default::default(),
        kv_state: Default::default(),
        status,
        revision: 1,
        pending_invocations: Default::default(),
        metadata: Default::default(),
        started_at: Some(Utc::now()),
        finished_at: None,
        termination_error: None,
        retention: None,
        timeline: Default::default(),
        timeline_boundary: None,
        incidents: Vec::new(),
        nodes: BTreeMap::from([(
            "work".into(),
            NodeState {
                name: "work".into(),
                status: node_status,
                ..Default::default()
            },
        )])
        .into(),
        hook_results: Vec::new(),
        control: Default::default(),
        pins: Default::default(),
    }
}

fn event(after: ExecutionView, sequence: u64) -> ExecutionEvent {
    ExecutionEvent {
        event_schema_version: EVENT_SCHEMA_VERSION,
        sequence,
        transition_id: format!("transition-{sequence}"),
        execution: after.execution.clone(),
        generation: after.generation,
        revision: after.revision,
        kind: "node_finished".into(),
        at: Utc::now(),
        before: None,
        after: Arc::new(after),
        cause: None,
        error: None,
        migration: None,
    }
}

fn clean_facts() -> BoundaryFacts {
    BoundaryFacts {
        available_from: Some(0),
        current_semantics: ENGINE_SEMANTICS_VERSION,
        identity_active: false,
        unconfirmed_effects: false,
    }
}

fn verdict(original: &ExecutionView, facts: BoundaryFacts) -> PrefixVerdict {
    validate_prefix(
        &[event(original.clone(), 0)],
        original,
        JournalSequence(0),
        facts,
    )
}

fn rejection(original: &ExecutionView, facts: BoundaryFacts) -> PrefixRejection {
    match verdict(original, facts) {
        PrefixVerdict::Rejected(rejection) => rejection,
        PrefixVerdict::Reusable { .. } => panic!("expected a rejection"),
    }
}

#[test]
fn a_boundary_at_the_end_of_an_attempt_is_reusable() {
    let original = view(WorkflowStatus::Succeeded, NodeStatus::Succeeded);
    match verdict(&original, clean_facts()) {
        PrefixVerdict::Reusable { range, seed, .. } => {
            assert_eq!(range.last_sequence, JournalSequence(0));
            assert_eq!(u64::from(seed), 7, "the prefix seed is inherited");
        }
        other => panic!("unexpected verdict: {other:?}"),
    }
}

#[test]
fn a_boundary_inside_an_attempt_is_rejected() {
    let original = view(WorkflowStatus::Succeeded, NodeStatus::Running);
    assert!(matches!(
        rejection(&original, clean_facts()),
        PrefixRejection::DanglingEffect { .. }
    ));
}

#[test]
fn an_effect_without_persisted_confirmation_is_rejected() {
    let original = view(WorkflowStatus::Succeeded, NodeStatus::Succeeded);
    let facts = BoundaryFacts {
        unconfirmed_effects: true,
        ..clean_facts()
    };
    assert!(matches!(
        rejection(&original, facts),
        PrefixRejection::UnconfirmedEffect { .. }
    ));
}

#[test]
fn a_non_terminal_execution_is_rejected_before_reading_a_prefix() {
    let original = view(WorkflowStatus::Running, NodeStatus::Pending);
    assert!(matches!(
        rejection(&original, clean_facts()),
        PrefixRejection::NotTerminal { .. }
    ));
}

#[test]
fn a_journal_compacted_past_the_boundary_is_rejected() {
    let original = view(WorkflowStatus::Succeeded, NodeStatus::Succeeded);
    let facts = BoundaryFacts {
        available_from: Some(4),
        ..clean_facts()
    };
    let rejected = rejection(&original, facts);
    assert!(matches!(
        rejected,
        PrefixRejection::JournalCompacted {
            available_from: 4,
            requested: 0
        }
    ));
    assert_eq!(
        CoreError::from(rejected).restart_remedy(),
        Some(RestartRemedy::AnotherBoundary)
    );
}

#[test]
fn a_partially_compensated_saga_is_rejected() {
    let mut original = view(WorkflowStatus::Succeeded, NodeStatus::Succeeded);
    original
        .state
        .insert(STATE_SAGA.into(), json!({"stack": [{"node": "reservar"}]}));
    assert!(matches!(
        rejection(&original, clean_facts()),
        PrefixRejection::OpenSaga { .. }
    ));
}

#[test]
fn a_child_that_outlives_the_prefix_is_rejected() {
    let mut original = view(WorkflowStatus::Succeeded, NodeStatus::Succeeded);
    original
        .pending_invocations
        .insert("invocation-1".into(), "child-1".into());

    assert!(matches!(
        rejection(&original, clean_facts()),
        PrefixRejection::OpenChild { .. }
    ));
}

#[test]
fn an_edited_definition_does_not_reject_the_boundary() {
    let mut original = view(WorkflowStatus::Succeeded, NodeStatus::Succeeded);
    original.definition_hash =
        DefinitionHash::new("original-definition-hash").expect("definition hash");

    assert!(matches!(
        verdict(&original, clean_facts()),
        PrefixVerdict::Reusable { .. }
    ));
}

#[test]
fn the_restart_key_separates_two_different_edited_definitions() {
    let original = ExecutionRef::new("orders", "run-0").expect("valid execution reference");
    let first = restart_key(&original, JournalSequence(12), "aaaaaaaaaaaaaaaaaaaa");
    let second = restart_key(&original, JournalSequence(12), "bbbbbbbbbbbbbbbbbbbb");

    assert_ne!(
        first, second,
        "deduplication would return an execution that ran with another definition"
    );
    assert!(first.starts_with("orders#restart@12#"));
}

#[test]
fn journal_boundary_values_and_rejections_round_trip_through_core_errors() {
    // Arrange
    let sequence = JournalSequence::from(9_u64);
    let seed = DurableSeed::from(17_u64);
    let rejections = vec![
        PrefixRejection::NotTerminal {
            status: WorkflowStatus::Running,
        },
        PrefixRejection::JournalCompacted {
            available_from: 4,
            requested: 2,
        },
        PrefixRejection::SequenceOutOfRange { last: 3 },
        PrefixRejection::DanglingEffect {
            sequence: 3,
            node: "work".into(),
        },
        PrefixRejection::UnconfirmedEffect { sequence: 3 },
        PrefixRejection::OpenSaga { sequence: 3 },
        PrefixRejection::OpenChild {
            child: "child/run".into(),
        },
        PrefixRejection::SemanticsIncompatible {
            pinned: ENGINE_SEMANTICS_VERSION,
            current: Version::new(2, 0, 0),
        },
        PrefixRejection::IdentityStillActive {
            execution_id: "execution".into(),
        },
    ];

    // Act
    let rendered = rejections
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>();
    let errors = rejections
        .into_iter()
        .map(CoreError::from)
        .collect::<Vec<_>>();

    // Assert
    assert_eq!(u64::from(sequence), 9);
    assert_eq!(sequence.to_string(), "9");
    assert_eq!(u64::from(seed), 17);
    assert_eq!(rendered.len(), 9);
    assert!(rendered.iter().all(|message| !message.is_empty()));
    assert!(matches!(errors[0], CoreError::RestartNotTerminal { .. }));
    assert!(matches!(
        errors[1],
        CoreError::JournalRangeUnavailable { .. }
    ));
    assert!(matches!(
        errors[2],
        CoreError::JournalBoundaryInvalid { .. }
    ));
    assert!(matches!(errors[3], CoreError::DanglingEffect { .. }));
    assert!(matches!(
        errors[4],
        CoreError::JournalBoundaryInvalid { .. }
    ));
    assert!(matches!(
        errors[5],
        CoreError::JournalBoundaryInvalid { .. }
    ));
    assert!(matches!(
        errors[6],
        CoreError::JournalBoundaryInvalid { .. }
    ));
    assert!(matches!(
        errors[7],
        CoreError::CapabilityIncompatible { .. }
    ));
    assert!(matches!(
        errors[8],
        CoreError::RestartIdentityConflict { .. }
    ));
}

#[test]
fn every_restart_rejection_reports_a_remedy() {
    let original = view(WorkflowStatus::Running, NodeStatus::Pending);
    let not_terminal = CoreError::from(rejection(&original, clean_facts()));
    assert_eq!(not_terminal.restart_remedy(), Some(RestartRemedy::None));

    let semantics = PrefixRejection::SemanticsIncompatible {
        pinned: Version::new(1, 0, 0),
        current: Version::new(2, 0, 0),
    };
    assert_eq!(
        CoreError::from(semantics).restart_remedy(),
        Some(RestartRemedy::AnotherVersion)
    );

    assert_eq!(
        CoreError::PreviewExpired {
            reason: "retention changed".into()
        }
        .restart_remedy(),
        Some(RestartRemedy::NewPreview)
    );

    assert_eq!(CoreError::ExecutionNotFound.restart_remedy(), None);
}

#[test]
fn a_rejection_never_leaks_node_payloads() {
    let mut original = view(WorkflowStatus::Succeeded, NodeStatus::Running);
    Arc::make_mut(
        &mut original
            .nodes_mut()
            .get_mut("work")
            .expect("the activity exists")
            .output,
    )
    .insert("iban".into(), json!("ES9121000418450200051332"));

    let message = CoreError::from(rejection(&original, clean_facts())).to_string();
    assert!(message.contains("work"), "identifies the activity");
    assert!(
        !message.contains("ES9121000418450200051332"),
        "must not leak the payload: {message}"
    );
}
