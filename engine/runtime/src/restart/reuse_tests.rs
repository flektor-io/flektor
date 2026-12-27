#![cfg(test)]

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Value, json};

use crate::contracts::ports::ExecutionEvent;
use crate::domain::workflow::WorkflowDocument;
use crate::domain::workflow::{NodeStatus, WorkflowStatus};
use crate::restart::boundary::{DurableSeed, JournalRange, JournalSequence};
use crate::restart::test_support::{event, execution, node, view_with};
use crate::restart::{
    MigrationDecision, RestartBlocker, RestartWarning, ReuseDecision, ReuseInputs, ReusePlan,
    ReuseReason, build_plan, derive_occurrences, preview_migration,
};

fn workflow(fetch_input: Value, title: &str) -> WorkflowDocument {
    let mut document = json!({
        "api_version": "1.0.0",
        "workflow": {"id": "orders", "name": title, "event_schema": {"type": "object"}, "entry": ["Fetch"]},
        "nodes": [
            {
                "id": "Fetch",
                "operation": "mapping",
                "input": null
            },
            {
                "id": "Report",
                "operation": "mapping",
                "input": {"values": {"done": true}}
            }
        ],
        "edges": [{"from": "Fetch", "to": "Report"}]
    });
    document["nodes"][0]["input"] = fetch_input;
    WorkflowDocument::from_json_str(&document.to_string()).expect("workflow document")
}

fn journal() -> Vec<ExecutionEvent> {
    let running = view_with(
        WorkflowStatus::Succeeded,
        BTreeMap::from([node("Fetch", NodeStatus::Running, json!({}))]),
    );
    let fetched = view_with(
        WorkflowStatus::Succeeded,
        BTreeMap::from([node("Fetch", NodeStatus::Succeeded, json!({"rows": 3}))]),
    );
    let reporting = view_with(
        WorkflowStatus::Succeeded,
        BTreeMap::from([
            node("Fetch", NodeStatus::Succeeded, json!({"rows": 3})),
            node("Report", NodeStatus::Running, json!({})),
        ]),
    );
    let reported = view_with(
        WorkflowStatus::Succeeded,
        BTreeMap::from([
            node("Fetch", NodeStatus::Succeeded, json!({"rows": 3})),
            node("Report", NodeStatus::Succeeded, json!({"ok": true})),
        ]),
    );
    vec![
        event(running, 0),
        event(fetched, 1),
        event(reporting, 2),
        event(reported, 3),
    ]
}

fn plan(source: &WorkflowDocument, target: &WorkflowDocument, unretained: &[&str]) -> ReusePlan {
    let events = journal();
    let occurrences = derive_occurrences(&events, JournalSequence(3));
    let unretained = unretained
        .iter()
        .map(|name| (*name).to_string())
        .collect::<BTreeSet<_>>();
    let source_execution = execution();
    build_plan(ReuseInputs {
        source_execution: &source_execution,
        source,
        target,
        prefix: JournalRange {
            first_sequence: JournalSequence(0),
            last_sequence: JournalSequence(3),
        },
        seed: DurableSeed(7),
        occurrences: &occurrences,
        unretained: &unretained,
        human_tasks_pending: &BTreeSet::new(),
    })
    .unwrap()
}

fn decision(plan: &ReusePlan, node: &str) -> ReuseDecision {
    plan.entries
        .iter()
        .find(|entry| entry.node_id == node)
        .unwrap_or_else(|| panic!("missing entry for {node}"))
        .decision
}

#[test]
fn occurrences_are_derived_from_the_journal_in_order() {
    let occurrences = derive_occurrences(&journal(), JournalSequence(3));

    assert_eq!(occurrences.len(), 2);
    assert_eq!(occurrences[0].node, "Fetch");
    assert_eq!(occurrences[0].occurrence, 0);
    assert_eq!(
        occurrences[0].range,
        JournalRange {
            first_sequence: JournalSequence(0),
            last_sequence: JournalSequence(1),
        },
        "the interval runs from its start to its end"
    );
    assert_eq!(occurrences[1].node, "Report");
}

#[test]
fn occurrences_stop_at_the_boundary() {
    let occurrences = derive_occurrences(&journal(), JournalSequence(1));

    assert_eq!(occurrences.len(), 1);
    assert_eq!(occurrences[0].node, "Fetch");
}

#[test]
fn a_semantically_equal_definition_reuses_everything() {
    let source = workflow(json!({"values": {"limit": 10}}), "Pedidos");
    let target = workflow(json!({"values": {"limit": 10}}), "Pedidos (corregido)");
    let plan = plan(&source, &target, &[]);

    assert_eq!(decision(&plan, "Fetch"), ReuseDecision::Reuse);
    assert_eq!(decision(&plan, "Report"), ReuseDecision::Reuse);
    assert!(plan.is_launchable());
    assert_eq!(
        plan.source_definition_fingerprint, plan.target_definition_fingerprint,
        "title is not part of the semantic fingerprint"
    );
}

#[test]
fn a_changed_command_reruns_the_node_and_everything_downstream() {
    let source = workflow(json!({"values": {"limit": 10}}), "Pedidos");
    let target = workflow(json!({"values": {"limit": 50}}), "Pedidos");
    let plan = plan(&source, &target, &[]);

    assert_eq!(decision(&plan, "Fetch"), ReuseDecision::Rerun);
    assert_eq!(
        decision(&plan, "Report"),
        ReuseDecision::Rerun,
        "reusing Report would feed it input that nobody produced"
    );

    let report = plan
        .entries
        .iter()
        .find(|entry| entry.node_id == "Report")
        .expect("Report is in the plan");
    assert_eq!(
        report.reason,
        ReuseReason::UpstreamRerun {
            node: "Fetch".into()
        }
    );
    assert!(report.output_fingerprint.is_none());
}

#[test]
fn an_expired_output_blocks_the_launch() {
    let source = workflow(json!({"values": {"limit": 10}}), "Pedidos");
    let target = workflow(json!({"values": {"limit": 10}}), "Pedidos");
    let plan = plan(&source, &target, &["Fetch"]);

    assert_eq!(decision(&plan, "Fetch"), ReuseDecision::Reject);
    assert!(!plan.is_launchable(), "a blocker prevents launch");
    assert_eq!(
        plan.blockers,
        vec![RestartBlocker::OutputNotRetained {
            node: "Fetch".into(),
            occurrence: 0,
        }]
    );
}

#[test]
fn an_expired_output_of_a_rerun_node_does_not_block() {
    let source = workflow(json!({"values": {"limit": 10}}), "Pedidos");
    let target = workflow(json!({"values": {"limit": 50}}), "Pedidos");
    let plan = plan(&source, &target, &["Fetch"]);

    assert_eq!(decision(&plan, "Fetch"), ReuseDecision::Rerun);
    assert!(plan.is_launchable());
}

#[test]
fn a_removed_node_is_not_applicable_and_warns() {
    let source = workflow(json!({"values": {"limit": 10}}), "Pedidos");
    let mut target = source.clone();
    target.nodes.retain(|node| node.id != "Report");
    let plan = plan(&source, &target, &[]);

    assert_eq!(decision(&plan, "Report"), ReuseDecision::NotApplicable);
    assert!(plan.warnings.contains(&RestartWarning::NodeRemoved {
        node: "Report".into()
    }));
}

#[test]
fn the_plan_is_deterministic_for_the_same_inputs() {
    let source = workflow(json!({"values": {"limit": 10}}), "Pedidos");
    let target = workflow(json!({"values": {"limit": 50}}), "Pedidos");

    assert_eq!(plan(&source, &target, &[]), plan(&source, &target, &[]));
}

#[test]
fn the_plan_reports_where_the_planner_resumes() {
    let source = workflow(json!({"values": {"limit": 10}}), "Pedidos");
    let target = workflow(json!({"values": {"limit": 50}}), "Pedidos");
    let plan = plan(&source, &target, &[]);

    assert_eq!(plan.first_non_reusable(), Some(JournalSequence(0)));
}

#[test]
fn migration_preview_reports_current_and_downstream_reruns_without_mutating_state() {
    let source = workflow(json!({"values": {"limit": 10}}), "Pedidos");
    let target = workflow(json!({"values": {"limit": 50}}), "Pedidos");
    let execution = view_with(
        WorkflowStatus::Succeeded,
        BTreeMap::from([
            node("Fetch", NodeStatus::Succeeded, json!({"rows": 3})),
            node("Report", NodeStatus::Succeeded, json!({"ok": true})),
        ]),
    );
    let preview = preview_migration(&execution, &source, &target).expect("migration preview");

    assert!(!preview.blocked);
    assert_eq!(
        preview
            .decisions
            .iter()
            .find(|entry| entry.current_node.as_deref() == Some("Fetch"))
            .map(|entry| entry.decision),
        Some(MigrationDecision::RerunFrom)
    );
    assert_eq!(execution.nodes["Fetch"].status, NodeStatus::Succeeded);
}
