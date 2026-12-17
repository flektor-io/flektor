use std::cmp::Ordering;
use std::collections::BTreeSet;

use crate::domain::context::{Locality, ProfileSelector, WorkerSelector};
use crate::domain::error::CoreError;
use crate::domain::node::{
    HookMoment, LifecycleHooks, NodeCacheContract, NodeDefinition, NodePolicies, NodeTemplate,
    OnBudgetExhausted, Operation, Precondition, TemplateBody,
};
use crate::domain::utils::{MAX_DOCUMENT_BYTES, Version};
use crate::domain::workflow::{
    COMPATIBILITY_BREAKING, COMPATIBILITY_COMPATIBLE, COMPATIBILITY_RISKY, ComparisonOptions,
    DefinitionDiff, DefinitionDiffError, DefinitionPatch, DiffChange, DiffEdge,
};
use crate::domain::workflow::{CompletionPolicy, ConstEntry, Edge, Endpoint, WorkflowDocument};
use serde_json::json;
use serde_json::{Map, Value};

use super::REDACTED_VALUE;

fn document() -> WorkflowDocument {
    WorkflowDocument::from_test_value(json!({
        "workflow": {"id": "orders", "entry": ["start"]},
        "nodes": [
            {"id": "start", "operation": "mapping"},
            {"id": "next", "operation": "mapping"}
        ],
        "edges": [{"from": "start", "to": "next", "on": "succeeded"}]
    }))
}

fn edge(source: &str, target: &str, event: &str) -> DiffEdge {
    DiffEdge {
        source: source.into(),
        target: target.into(),
        event: event.into(),
        expression_path: "$.0".into(),
        condition: None,
    }
}

fn template(description: &str) -> NodeTemplate {
    NodeTemplate {
        description: description.into(),
        template: TemplateBody {
            operation: Operation::Mapping,
            input: Map::new(),
            policies: NodePolicies::default(),
            preconditions: Vec::new(),
        },
        input_schema: Map::new(),
        output_schema: None,
    }
}

fn change(
    change_type: &str,
    path: &str,
    before: Option<Value>,
    after: Option<Value>,
) -> DiffChange {
    DiffChange {
        change_type: change_type.into(),
        path: path.into(),
        message: path.into(),
        compatibility: COMPATIBILITY_RISKY.into(),
        before,
        after,
        before_path: None,
        after_path: None,
    }
}

#[test]
fn public_helpers_and_defaults_are_observable() {
    // Arrange
    let options: ComparisonOptions = serde_json::from_value(json!({
        "redactSensitiveValues": true,
        "sensitivePaths": ["nodes.start.input.token"]
    }))
    .expect("options");
    let error = DefinitionDiffError::InvalidPatch("bad path".into());

    // Act
    let summary = DefinitionDiff::compare(&document(), &document())
        .expect("diff")
        .summary();
    let validation = DefinitionDiff::validate_acyclic(&document());
    let value = DefinitionDiff::diff(&document(), &document());
    assert!(matches!(&error, DefinitionDiffError::InvalidPatch(_)));
    let core_error: CoreError = error.into();

    // Assert
    assert!(options.detect_renames);
    assert!(options.redact_sensitive_values);
    assert_eq!(summary["changed"], json!(false));
    assert!(validation.is_ok());
    assert_eq!(value.expect("value")["changed"], json!(false));
    assert_eq!(core_error.to_string(), "<redacted>");
}

#[test]
fn additions_removals_and_disabled_rename_detection_are_reported() {
    // Arrange
    let mut base = document();
    base.nodes.push(NodeDefinition {
        id: "entry-source".into(),
        operation: Operation::Mapping,
        ..NodeDefinition::default()
    });
    let mut target = base.clone();
    target.nodes.retain(|node| node.id != "next");
    target.edges.clear();
    target.nodes.push(NodeDefinition {
        id: "added".into(),
        operation: Operation::Mapping,
        input: Map::from_iter([("added".into(), json!(true))]),
        ..NodeDefinition::default()
    });
    target.workflow.entry.push("added".into());

    // Act
    let report = DefinitionDiff::compare(&base, &target).expect("diff");
    let mut renamed = base.clone();
    renamed.nodes[1].id = "renamed".into();
    renamed.edges[0].to = Endpoint::node("renamed");
    let without_rename = DefinitionDiff::compare_with_options(
        &base,
        &renamed,
        &ComparisonOptions {
            detect_renames: false,
            ..ComparisonOptions::default()
        },
    )
    .expect("diff without rename detection");

    // Assert
    assert!(report.nodes_removed.contains(&"next".into()));
    assert!(report.nodes_added.contains(&"added".into()));
    assert_eq!(report.suggested_bump, "major");
    assert!(without_rename.nodes_removed.contains(&"next".into()));
    assert!(without_rename.nodes_added.contains(&"renamed".into()));
}

#[test]
fn ambiguous_rename_candidates_remain_structural_changes() {
    // Arrange
    let base = WorkflowDocument::from_test_value(json!({
        "workflow": {"id": "rename", "entry": ["old-a"]},
        "nodes": [
            {"id": "old-a", "operation": "mapping"},
            {"id": "old-b", "operation": "mapping"}
        ]
    }));
    let target = WorkflowDocument::from_test_value(json!({
        "workflow": {"id": "rename", "entry": ["new"]},
        "nodes": [{"id": "new", "operation": "mapping"}]
    }));

    // Act
    let report = DefinitionDiff::compare(&base, &target).expect("diff");

    // Assert
    assert!(report.nodes_removed.contains(&"old-a".into()));
    assert!(report.nodes_removed.contains(&"old-b".into()));
    assert!(report.nodes_added.contains(&"new".into()));
    assert!(
        !report
            .changes
            .iter()
            .any(|change| change.change_type == "renamed_node")
    );
}

#[test]
fn rich_node_changes_cover_all_node_field_classifications() {
    // Arrange
    let mut base = document();
    base.nodes.push(NodeDefinition {
        id: "source".into(),
        operation: Operation::Mapping,
        ..NodeDefinition::default()
    });
    base.nodes[0].template = None;
    base.nodes[0].with = Map::from_iter([("same".into(), json!(1)), ("removed".into(), json!(2))]);
    base.nodes[0].input = Map::from_iter([("same".into(), json!(1)), ("removed".into(), json!(2))]);
    base.nodes[0].preconditions = vec![Precondition {
        condition: Map::from_iter([("value".into(), json!(1))]),
        negate: false,
        id: Some("guard".into()),
    }];
    base.nodes[0].policies = NodePolicies {
        timeout: Some(100),
        ..NodePolicies::default()
    };
    base.nodes[0].output_schema = Some(Map::from_iter([
        ("type".into(), json!("object")),
        ("properties".into(), json!({"value": {"type": "string"}})),
    ]));
    base.nodes[0].cache = Some(NodeCacheContract {
        label: "base".into(),
        store: "memory".into(),
        ..NodeCacheContract::default()
    });
    base.nodes[0].placement = Some(WorkerSelector::default());
    let mut target = base.clone();
    target.nodes[0].template = Some("standard".into());
    target.nodes[0].with.remove("removed");
    target.nodes[0].with.insert("added".into(), json!(3));
    target.edges[0].when = Some(Map::from_iter([("kind".into(), json!("ok"))]));
    target.nodes[0].respond = true;
    target.nodes[0].input.remove("removed");
    target.nodes[0].input.insert("added".into(), json!(3));
    target.nodes[0].preconditions[0].condition["value"] = json!(2);
    target.nodes[0].policies.timeout = Some(200);
    target.nodes[0].output_schema = Some(Map::from_iter([
        ("type".into(), json!("object")),
        (
            "properties".into(),
            json!({"value": {"type": "integer"}, "extra": {"type": "string"}}),
        ),
    ]));
    target.nodes[0].cache.as_mut().expect("cache").label = "target".into();
    target.nodes[0].placement = Some(WorkerSelector {
        locality: Locality::Remote,
        ..WorkerSelector::default()
    });

    // Act
    let report = DefinitionDiff::compare(&base, &target).expect("diff");

    // Assert
    for kind in [
        "template_changed",
        "with_changed",
        "response_changed",
        "input_changed",
        "precondition_changed",
        "policy_changed",
        "cache_changed",
        "placement_changed",
    ] {
        assert!(
            report
                .changes
                .iter()
                .any(|change| change.change_type == kind),
            "missing {kind}"
        );
    }
    assert!(
        report
            .changes
            .iter()
            .any(|change| change.path == "nodes.start.outputSchema.properties.extra")
    );
}

#[test]
fn workflow_fields_and_resource_changes_are_classified() {
    // Arrange
    let base = document();
    let mut target = base.clone();
    target.api_version = Version::new(2, 0, 0);
    target.workflow.name = "orders v2".into();
    target.workflow.completion_policy = CompletionPolicy::AllCompleted;
    target.workflow.response_node = Some("next".into());
    target.workflow.input_schema = Some(Map::from_iter([("type".into(), json!("object"))]));
    target.workflow.event_schema = Some(Map::from_iter([("type".into(), json!("object"))]));
    target.workflow.event_mapping = Some(Map::from_iter([("id".into(), json!("$.id"))]));
    target.workflow.sensitive_data = vec!["token".into()];
    target.workflow.output_mode = Some("buffered".into());
    target.workflow.metrics_policy = Some(Default::default());
    target.workflow.store_policy = Some(Map::from_iter([("backend".into(), json!("memory"))]));
    target.workflow.runtime_profile = Some(ProfileSelector::new("safe"));
    target.workflow.placement = Some(WorkerSelector::default());
    target.workflow.queue = Some("orders".into());
    target.workflow.decision_budget_ms = Some(100);
    target.workflow.on_budget_exhausted = Some(OnBudgetExhausted::Degrade {
        node: "next".into(),
    });
    target.consts = vec![ConstEntry(Map::from_iter([("answer".into(), json!(42))]))];
    target.hooks = LifecycleHooks {
        init: Some(Box::new(NodeDefinition {
            id: "init".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        })),
        ..LifecycleHooks::default()
    };
    target
        .node_templates
        .insert("standard".into(), template("one"));

    // Act
    let report = DefinitionDiff::compare(&base, &target).expect("diff");

    // Assert
    assert!(report.top_level_changed);
    assert!(
        report
            .changes
            .iter()
            .any(|change| change.change_type == "api_version_changed")
    );
    assert!(
        report
            .changes
            .iter()
            .any(|change| change.change_type == "constant_changed")
    );
    assert!(
        report
            .changes
            .iter()
            .any(|change| change.change_type == "hook_added")
    );
    assert!(
        report
            .changes
            .iter()
            .any(|change| change.change_type == "template_added")
    );
    assert_eq!(report.compatibility, COMPATIBILITY_BREAKING);
}

#[test]
fn invalid_documents_report_each_structural_reason() {
    // Arrange
    let mut blank_workflow = document();
    blank_workflow.workflow.id = " ".into();
    let mut blank_node = document();
    blank_node.nodes[0].id = " ".into();
    let mut duplicate_node = document();
    duplicate_node.nodes.push(duplicate_node.nodes[0].clone());
    let mut invalid_trigger = document();
    invalid_trigger.edges = vec![Edge {
        from: Endpoint::node(""),
        to: Endpoint::node("next"),
        on: None,
        when: None,
        error: None,
    }];

    // Act
    let blank_workflow_result = DefinitionDiff::compare(&document(), &blank_workflow);
    let blank_node_result = DefinitionDiff::compare(&document(), &blank_node);
    let duplicate_node_result = DefinitionDiff::compare(&document(), &duplicate_node);
    let invalid_trigger_result = DefinitionDiff::compare(&document(), &invalid_trigger);
    let index_result = DefinitionDiff::index_nodes(&duplicate_node, "test");

    // Assert
    assert!(matches!(
        blank_workflow_result,
        Err(DefinitionDiffError::InvalidDocument { reason, .. })
            if reason.contains("workflow.id")
    ));
    assert!(matches!(
        blank_node_result,
        Err(DefinitionDiffError::InvalidDocument { reason, .. })
            if reason.contains("node id")
    ));
    assert!(matches!(
        duplicate_node_result,
        Err(DefinitionDiffError::InvalidDocument { reason, .. })
            if reason.contains("duplicate node id")
    ));
    assert!(matches!(
        invalid_trigger_result,
        Err(DefinitionDiffError::InvalidDocument { reason, .. })
            if reason.contains("edge")
    ));
    assert!(matches!(
        index_result,
        Err(DefinitionDiffError::InvalidDocument { reason, .. })
            if reason.contains("duplicate node id")
    ));
}

#[test]
fn schema_comparison_covers_add_remove_and_nested_constraints() {
    // Arrange
    let options = ComparisonOptions::default();
    let mut changes = Vec::new();
    let added = json!({
        "type": "object",
        "properties": {"new": {"type": "string"}}
    });
    let removed = json!({
        "type": "object",
        "properties": {"old": {"type": "string"}}
    });
    let before = json!({
        "type": "string",
        "const": "before",
        "minimum": 1,
        "required": ["kept", "removed"],
        "enum": ["before"],
        "properties": {
            "removed": {"type": "string"},
            "changed": {"type": "string"}
        }
    });
    let after = json!({
        "type": "number",
        "const": "after",
        "minimum": 2,
        "required": ["kept"],
        "enum": ["after"],
        "properties": {
            "added": {"type": "string"},
            "changed": {"type": "integer"}
        }
    });
    let scalar = json!(true);

    // Act
    DefinitionDiff::compare_schema(
        None,
        Some(&added),
        "workflow.inputSchema",
        true,
        &options,
        &mut changes,
    );
    DefinitionDiff::compare_schema(
        Some(&removed),
        None,
        "workflow.inputSchema",
        true,
        &options,
        &mut changes,
    );
    DefinitionDiff::compare_schema(
        Some(&removed),
        None,
        "nodes.start.outputSchema",
        false,
        &options,
        &mut changes,
    );
    DefinitionDiff::compare_schema(
        Some(&scalar),
        Some(&added),
        "schema",
        false,
        &options,
        &mut changes,
    );
    DefinitionDiff::compare_schema(
        Some(&removed),
        Some(&scalar),
        "schema",
        false,
        &options,
        &mut changes,
    );
    DefinitionDiff::compare_schema(Some(&scalar), None, "schema", false, &options, &mut changes);
    DefinitionDiff::compare_schema(
        Some(&before),
        Some(&after),
        "schema",
        true,
        &options,
        &mut changes,
    );
    let mut non_input_changes = Vec::new();
    DefinitionDiff::compare_schema(
        Some(&removed),
        Some(&json!({"type": "object", "properties": {}})),
        "schema",
        false,
        &options,
        &mut non_input_changes,
    );
    let required_added =
        DefinitionDiff::required_compatibility(Some(&json!(["a"])), Some(&json!(["a", "b"])));
    let required_removed =
        DefinitionDiff::required_compatibility(Some(&json!(["a", "b"])), Some(&json!(["a"])));
    let scalar_set = DefinitionDiff::canonical_schema_set(Some(&scalar));
    let schema_removed = DefinitionDiff::schema_compatibility(Some(&before), None, false);

    // Assert
    assert!(
        changes
            .iter()
            .any(|change| change.change_type == "schema_changed")
    );
    assert!(
        changes
            .iter()
            .any(|change| change.change_type == "schema_required_changed")
    );
    assert!(
        changes
            .iter()
            .any(|change| change.change_type == "schema_constraint_changed")
    );
    assert!(
        changes
            .iter()
            .any(|change| change.change_type == "schema_property_changed")
    );
    assert!(
        non_input_changes
            .iter()
            .any(|change| { change.compatibility == COMPATIBILITY_BREAKING })
    );
    assert_eq!(required_added, COMPATIBILITY_BREAKING);
    assert_eq!(required_removed, COMPATIBILITY_COMPATIBLE);
    assert_eq!(scalar_set, Some(scalar));
    assert_eq!(schema_removed, COMPATIBILITY_BREAKING);
}

#[test]
fn value_helpers_redact_recursively_and_render_all_change_messages() {
    // Arrange
    let options = ComparisonOptions::default();
    let before = json!({
        "same": 1,
        "removed": true,
        "nested": {"kept": "before"}
    });
    let after = json!({
        "same": 1,
        "added": false,
        "nested": {"kept": "after"}
    });
    let mut changes = Vec::new();
    let mut redaction_options = ComparisonOptions {
        redact_sensitive_values: true,
        ..ComparisonOptions::default()
    };
    redaction_options
        .sensitive_paths
        .insert("root.items[1].token".into());

    // Act
    DefinitionDiff::push_value_changes(
        "field_changed",
        "root",
        Some(&before),
        Some(&after),
        COMPATIBILITY_RISKY,
        &options,
        &mut changes,
    );
    DefinitionDiff::push_atomic_change(
        "field_removed",
        "root.removed",
        Some(&json!(true)),
        None,
        COMPATIBILITY_RISKY,
        &options,
        &mut changes,
    );
    DefinitionDiff::push_atomic_change(
        "field_added",
        "root.added",
        None,
        Some(&json!(false)),
        COMPATIBILITY_RISKY,
        &options,
        &mut changes,
    );
    DefinitionDiff::push_atomic_change(
        "field_unchanged",
        "root.same",
        Some(&json!(1)),
        Some(&json!(1)),
        COMPATIBILITY_RISKY,
        &options,
        &mut changes,
    );
    let redacted = DefinitionDiff::redact(
        json!({
            "items": ["safe", {"token": "secret"}],
            "enabled": true,
            "empty": null
        }),
        "root",
        &redaction_options,
    );
    let exact = DefinitionDiff::redact(
        json!("secret"),
        "root.secret",
        &ComparisonOptions {
            redact_sensitive_values: true,
            sensitive_paths: BTreeSet::from(["root.secret.*".into()]),
            ..ComparisonOptions::default()
        },
    );

    // Assert
    assert!(
        changes
            .iter()
            .any(|change| change.message.contains("was removed"))
    );
    assert!(
        changes
            .iter()
            .any(|change| change.message.contains("was added"))
    );
    assert_eq!(redacted["items"][1]["token"], json!(REDACTED_VALUE));
    assert_eq!(redacted["items"][0], json!("safe"));
    assert_eq!(exact, json!(REDACTED_VALUE));
    assert_eq!(DefinitionDiff::camel("output_schema"), "outputSchema");
    assert_eq!(
        DefinitionDiff::node_from_path("nodes.start.input"),
        Some("start".into())
    );
    assert_eq!(DefinitionDiff::node_from_path("workflow.name"), None);
}

#[test]
fn edge_helpers_cover_nested_triggers_and_ordering() {
    // Arrange
    let document = WorkflowDocument::from_test_value(json!({
        "workflow": {"id": "orders", "entry": ["source"]},
        "nodes": [
            {"id": "source", "operation": "mapping"},
            {"id": "other", "operation": "mapping"},
            {"id": "target", "operation": "mapping"}
        ],
        "edges": [{
            "from": {"all": ["source", "other"]},
            "to": "target",
            "when": {"kind": "ok"}
        }]
    }));

    // Act
    let edges = DefinitionDiff::edges(&document);
    let first = edge("source", "target", "finished");
    let second = edge("other", "target", "succeeded");

    // Assert
    assert_eq!(edges.len(), 2);
    assert!(edges.iter().any(|item| item.source == "source"));
    assert!(edges.iter().any(|item| item.source == "other"));
    assert_eq!(first.partial_cmp(&second), Some(Ordering::Greater));
    assert_eq!(format!("{first}"), "source → target (finished)");
}

#[test]
fn compatibility_helpers_cover_each_policy() {
    // Arrange
    let changes = [
        DiffChange {
            compatibility: COMPATIBILITY_COMPATIBLE.into(),
            ..change("name", "workflow.name", None, None)
        },
        DiffChange {
            compatibility: COMPATIBILITY_RISKY.into(),
            ..change("queue", "workflow.queue", None, None)
        },
        DiffChange {
            compatibility: COMPATIBILITY_BREAKING.into(),
            ..change("id", "workflow.id", None, None)
        },
    ];

    // Act
    let compatible = DefinitionDiff::overall_compatibility(&changes[..1]);
    let risky = DefinitionDiff::overall_compatibility(&changes[..2]);
    let breaking = DefinitionDiff::overall_compatibility(&changes);
    let patch = DefinitionDiff::suggest_bump(&changes[..1]);
    let minor =
        DefinitionDiff::suggest_bump(&[change("added_edge", "edges.a.b", None, Some(json!({})))]);
    let major = DefinitionDiff::suggest_bump(&changes);
    let workflow_fields = [
        ("name", COMPATIBILITY_COMPATIBLE),
        ("sensitive_data", COMPATIBILITY_COMPATIBLE),
        ("metrics_policy", COMPATIBILITY_COMPATIBLE),
        ("response_node", COMPATIBILITY_BREAKING),
        ("completion_policy", COMPATIBILITY_RISKY),
        ("event_mapping", COMPATIBILITY_RISKY),
        ("output_mode", COMPATIBILITY_RISKY),
        ("runtime_profile", COMPATIBILITY_RISKY),
        ("placement", COMPATIBILITY_RISKY),
        ("queue", COMPATIBILITY_RISKY),
        ("decision_budget_ms", COMPATIBILITY_RISKY),
        ("on_budget_exhausted", COMPATIBILITY_RISKY),
        ("id", COMPATIBILITY_BREAKING),
        ("api_version", COMPATIBILITY_BREAKING),
        ("unknown", COMPATIBILITY_RISKY),
    ];

    // Assert
    assert_eq!(compatible, COMPATIBILITY_COMPATIBLE);
    assert_eq!(risky, COMPATIBILITY_RISKY);
    assert_eq!(breaking, COMPATIBILITY_BREAKING);
    assert_eq!(patch, "patch");
    assert_eq!(minor, "minor");
    assert_eq!(major, "major");
    for (field, expected) in workflow_fields {
        assert_eq!(DefinitionDiff::workflow_compatibility(field), expected);
    }
}

#[test]
fn patch_generation_covers_every_change_kind() {
    // Arrange
    let node = NodeDefinition {
        id: "extra".into(),
        operation: Operation::Mapping,
        ..NodeDefinition::default()
    };
    let node_value = serde_json::to_value(&node).expect("node");
    let edge_value = serde_json::to_value(edge("source", "target", "finished")).expect("edge");
    let template_value = serde_json::to_value(template("one")).expect("template");
    let hook_changes = HookMoment::ALL.into_iter().map(|moment| {
        let path = match moment {
            HookMoment::Init => "hooks.init",
            HookMoment::Success => "hooks.success",
            HookMoment::Failure => "hooks.failure",
            HookMoment::Cancelled => "hooks.cancelled",
            HookMoment::Exit => "hooks.exit",
        };
        change(
            "hook_changed",
            path,
            Some(node_value.clone()),
            Some(node_value.clone()),
        )
    });
    let mut changes = vec![
        change("added_node", "nodes.extra", None, Some(node_value.clone())),
        change(
            "removed_node",
            "nodes.extra",
            Some(node_value.clone()),
            None,
        ),
        change(
            "added_edge",
            "edges.source.target",
            None,
            Some(edge_value.clone()),
        ),
        change(
            "removed_edge",
            "edges.source.target",
            Some(edge_value.clone()),
            None,
        ),
        change(
            "workflow_changed",
            "workflow.name",
            Some(json!("before")),
            Some(json!("after")),
        ),
        change(
            "api_version_changed",
            "apiVersion",
            Some(json!("1.0.0")),
            Some(json!("2.0.0")),
        ),
        change(
            "constant_changed",
            "consts",
            Some(json!([])),
            Some(json!([{"answer": 42}])),
        ),
        change(
            "template_added",
            "nodeTemplates.standard",
            None,
            Some(template_value),
        ),
        change(
            "input_changed",
            "nodes.start.input.value",
            Some(json!(1)),
            Some(json!(2)),
        ),
    ];
    changes.extend(hook_changes);
    let mut rename = change(
        "renamed_node",
        "nodes.old",
        Some(node_value),
        Some(json!({})),
    );
    rename.before_path = Some("nodes.old".into());
    rename.after_path = Some("nodes.new".into());
    changes.push(rename);

    // Act
    let patches = DefinitionPatch::from_diff(&DefinitionDiff {
        changed: true,
        changes,
        suggested_bump: "major".into(),
        compatibility: COMPATIBILITY_BREAKING.into(),
        nodes_added: Vec::new(),
        nodes_removed: Vec::new(),
        nodes_changed: Vec::new(),
        edges_added: Vec::new(),
        edges_removed: Vec::new(),
        affected_nodes: Vec::new(),
        top_level_changed: true,
        base_fingerprint: None,
        target_fingerprint: None,
    })
    .expect("patches");

    // Assert
    assert_eq!(patches.len(), 15);
    assert!(
        patches
            .iter()
            .any(|patch| matches!(patch, DefinitionPatch::RenameNode { .. }))
    );
    assert!(patches.iter().any(|patch| matches!(
        patch,
        DefinitionPatch::UpdateHook {
            moment: HookMoment::Exit,
            ..
        }
    )));
}

#[test]
fn patch_generation_rejects_malformed_changes() {
    // Arrange
    let invalid = [
        change("added_node", "nodes.x", None, None),
        change("removed_node", "nodes.x", None, None),
        change("renamed_node", "nodes.x", None, None),
        change("added_edge", "edges.x.y", None, None),
        change("removed_edge", "edges.x.y", None, None),
        change("added_edge", "edges.x.y", None, Some(json!("bad"))),
        change("removed_edge", "edges.x.y", Some(json!("bad")), None),
        change("hook_changed", "hooks.unknown", None, None),
        change("unknown", "workflow", None, None),
    ];

    // Act
    let results = invalid
        .into_iter()
        .map(|change| {
            DefinitionPatch::from_diff(&DefinitionDiff {
                changed: true,
                changes: vec![change],
                suggested_bump: "patch".into(),
                compatibility: COMPATIBILITY_COMPATIBLE.into(),
                nodes_added: Vec::new(),
                nodes_removed: Vec::new(),
                nodes_changed: Vec::new(),
                edges_added: Vec::new(),
                edges_removed: Vec::new(),
                affected_nodes: Vec::new(),
                top_level_changed: false,
                base_fingerprint: None,
                target_fingerprint: None,
            })
        })
        .collect::<Vec<_>>();

    // Assert
    assert!(results.iter().all(|result| result.is_err()));
}

#[test]
fn patch_application_covers_success_and_failure_paths() {
    // Arrange
    let base = document();
    let extra = NodeDefinition {
        id: "extra".into(),
        operation: Operation::Mapping,
        ..NodeDefinition::default()
    };
    let edge = edge("source", "target", "finished");
    let node_value = serde_json::to_value(NodeDefinition {
        id: "hook".into(),
        operation: Operation::Mapping,
        ..NodeDefinition::default()
    })
    .expect("node");

    // Act
    let mut added = base.clone();
    DefinitionPatch::AddNode {
        node: extra.clone(),
    }
    .apply(&mut added)
    .expect("add");
    let duplicate_add = DefinitionPatch::AddNode { node: extra }.apply(&mut added);

    let mut removed = base.clone();
    let next = removed.node("next").expect("next").clone();
    DefinitionPatch::RemoveNode { node: next }
        .apply(&mut removed)
        .expect("remove");
    let missing_remove = DefinitionPatch::RemoveNode {
        node: NodeDefinition {
            id: "missing".into(),
            ..NodeDefinition::default()
        },
    }
    .apply(&mut removed);

    let mut renamed = base.clone();
    DefinitionPatch::RenameNode {
        from: "next".into(),
        to: "renamed".into(),
    }
    .apply(&mut renamed)
    .expect("rename");
    let conflict_rename = DefinitionPatch::RenameNode {
        from: "renamed".into(),
        to: "start".into(),
    }
    .apply(&mut renamed);
    let missing_rename = DefinitionPatch::RenameNode {
        from: "missing".into(),
        to: "new".into(),
    }
    .apply(&mut renamed);

    let mut updated = base.clone();
    DefinitionPatch::UpdateNodeField {
        node_id: "start".into(),
        path: "nodes.start.input.value".into(),
        before: None,
        after: Some(json!(7)),
    }
    .apply(&mut updated)
    .expect("update");
    DefinitionPatch::UpdateNodeField {
        node_id: "start".into(),
        path: "nodes.start.input.value".into(),
        before: Some(json!(7)),
        after: None,
    }
    .apply(&mut updated)
    .expect("remove field");
    let missing_update = DefinitionPatch::UpdateNodeField {
        node_id: "missing".into(),
        path: "nodes.missing.input.value".into(),
        before: None,
        after: Some(json!(1)),
    }
    .apply(&mut updated);
    let invalid_update_path = DefinitionPatch::UpdateNodeField {
        node_id: "start".into(),
        path: "invalid".into(),
        before: None,
        after: Some(json!(1)),
    }
    .apply(&mut updated);
    let invalid_update_value = DefinitionPatch::UpdateNodeField {
        node_id: "start".into(),
        path: "nodes.start.operation".into(),
        before: None,
        after: Some(json!(true)),
    }
    .apply(&mut updated);

    let mut workflow = base.clone();
    let version = serde_json::to_value(Version::new(2, 0, 0)).expect("version");
    DefinitionPatch::UpdateWorkflowField {
        path: "apiVersion".into(),
        before: None,
        after: Some(version),
    }
    .apply(&mut workflow)
    .expect("api version");
    DefinitionPatch::UpdateWorkflowField {
        path: "workflow.name".into(),
        before: None,
        after: Some(json!("renamed")),
    }
    .apply(&mut workflow)
    .expect("workflow field");
    let missing_api_version = DefinitionPatch::UpdateWorkflowField {
        path: "apiVersion".into(),
        before: None,
        after: None,
    }
    .apply(&mut workflow);
    let invalid_api_version = DefinitionPatch::UpdateWorkflowField {
        path: "apiVersion".into(),
        before: None,
        after: Some(json!(true)),
    }
    .apply(&mut workflow);
    let invalid_workflow_path = DefinitionPatch::UpdateWorkflowField {
        path: "workflow.unknown".into(),
        before: None,
        after: Some(json!(true)),
    }
    .apply(&mut workflow);

    let mut resources = base.clone();
    let const_value = json!([{"answer": 42}]);
    DefinitionPatch::UpdateConstant {
        path: "consts".into(),
        before: None,
        after: Some(const_value),
    }
    .apply(&mut resources)
    .expect("constant");
    let missing_constant = DefinitionPatch::UpdateConstant {
        path: "consts".into(),
        before: None,
        after: None,
    }
    .apply(&mut resources);
    let invalid_constant = DefinitionPatch::UpdateConstant {
        path: "consts".into(),
        before: None,
        after: Some(json!([1])),
    }
    .apply(&mut resources);

    let mut template_document = base.clone();
    DefinitionPatch::UpdateTemplate {
        name: "standard".into(),
        before: None,
        after: Some(serde_json::to_value(template("one")).expect("template")),
    }
    .apply(&mut template_document)
    .expect("template");
    DefinitionPatch::UpdateTemplate {
        name: "standard".into(),
        before: None,
        after: None,
    }
    .apply(&mut template_document)
    .expect("remove template");
    let invalid_template = DefinitionPatch::UpdateTemplate {
        name: "standard".into(),
        before: None,
        after: Some(json!({})),
    }
    .apply(&mut template_document);

    let mut hooks = base.clone();
    for moment in HookMoment::ALL {
        DefinitionPatch::UpdateHook {
            moment,
            before: None,
            after: Some(node_value.clone()),
        }
        .apply(&mut hooks)
        .expect("hook");
    }
    DefinitionPatch::UpdateHook {
        moment: HookMoment::Init,
        before: Some(node_value.clone()),
        after: None,
    }
    .apply(&mut hooks)
    .expect("remove hook");
    let invalid_hook = DefinitionPatch::UpdateHook {
        moment: HookMoment::Exit,
        before: None,
        after: Some(json!({})),
    }
    .apply(&mut hooks);
    let mut edge_document = base.clone();
    let add_edge = DefinitionPatch::AddEdge {
        edge: edge.clone(),
        after_trigger: Some(json!({"event": "node.source.finished"})),
    }
    .apply(&mut edge_document);
    let remove_edge = DefinitionPatch::RemoveEdge {
        edge,
        after_trigger: None,
    }
    .apply(&mut edge_document);

    // Assert
    assert!(duplicate_add.is_err());
    assert!(missing_remove.is_err());
    assert!(conflict_rename.is_err());
    assert!(missing_rename.is_err());
    assert!(missing_update.is_err());
    assert!(invalid_update_path.is_err());
    assert!(invalid_update_value.is_err());
    assert!(missing_api_version.is_err());
    assert!(invalid_api_version.is_err());
    assert!(invalid_workflow_path.is_err());
    assert!(missing_constant.is_err());
    assert!(invalid_constant.is_err());
    assert!(invalid_template.is_err());
    assert!(invalid_hook.is_err());
    assert!(add_edge.is_ok());
    assert!(remove_edge.is_ok());
    assert_eq!(updated.nodes[0].input.get("value"), None);
}

#[test]
fn resource_additions_removals_and_unchanged_values_are_classified() {
    // Arrange
    let base = document();
    let mut with_resources = base.clone();
    with_resources
        .node_templates
        .insert("standard".into(), template("one"));
    with_resources.hooks = LifecycleHooks {
        init: Some(Box::new(NodeDefinition {
            id: "init".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        })),
        ..LifecycleHooks::default()
    };
    let mut changed_resources = with_resources.clone();
    changed_resources
        .node_templates
        .get_mut("standard")
        .expect("template")
        .description = "two".into();
    changed_resources
        .hooks
        .init
        .as_mut()
        .expect("hook")
        .input
        .insert("changed".into(), json!(true));
    let mut removed_resources = with_resources.clone();
    removed_resources.node_templates.clear();
    removed_resources.hooks = LifecycleHooks::default();

    // Act
    let added = DefinitionDiff::compare(&base, &with_resources).expect("added");
    let changed = DefinitionDiff::compare(&with_resources, &changed_resources).expect("changed");
    let removed = DefinitionDiff::compare(&with_resources, &removed_resources).expect("removed");
    let unchanged = DefinitionDiff::compare(&with_resources, &with_resources).expect("unchanged");

    // Assert
    assert!(
        added
            .changes
            .iter()
            .any(|change| change.change_type == "template_added")
    );
    assert!(
        added
            .changes
            .iter()
            .any(|change| change.change_type == "hook_added")
    );
    assert!(
        changed
            .changes
            .iter()
            .any(|change| change.change_type == "template_changed")
    );
    assert!(
        changed
            .changes
            .iter()
            .any(|change| change.change_type == "hook_changed")
    );
    assert!(
        removed
            .changes
            .iter()
            .any(|change| change.change_type == "template_removed")
    );
    assert!(
        removed
            .changes
            .iter()
            .any(|change| change.change_type == "hook_removed")
    );
    assert!(unchanged.changes.is_empty());
}

#[test]
fn oversized_documents_are_rejected_by_the_byte_limit() {
    // Arrange
    let mut target = document();
    target.nodes[0].input.insert(
        "payload".into(),
        Value::String("x".repeat(MAX_DOCUMENT_BYTES)),
    );

    // Act
    let result = DefinitionDiff::compare(&document(), &target);

    // Assert
    assert!(matches!(
        result,
        Err(DefinitionDiffError::InvalidDocument { reason, .. })
            if reason.contains("byte limit")
    ));
}

#[test]
fn patch_inverse_and_json_path_validation_are_complete() {
    // Arrange
    let node = NodeDefinition {
        id: "node".into(),
        operation: Operation::Mapping,
        ..NodeDefinition::default()
    };
    let edge = edge("source", "target", "finished");
    let patches = vec![
        DefinitionPatch::AddNode { node: node.clone() },
        DefinitionPatch::RemoveNode { node: node.clone() },
        DefinitionPatch::RenameNode {
            from: "old".into(),
            to: "new".into(),
        },
        DefinitionPatch::UpdateNodeField {
            node_id: "node".into(),
            path: "nodes.node.input.value".into(),
            before: None,
            after: Some(json!(1)),
        },
        DefinitionPatch::AddEdge {
            edge: edge.clone(),
            after_trigger: Some(json!({})),
        },
        DefinitionPatch::RemoveEdge {
            edge,
            after_trigger: None,
        },
        DefinitionPatch::UpdateWorkflowField {
            path: "workflow.name".into(),
            before: Some(json!("old")),
            after: Some(json!("new")),
        },
        DefinitionPatch::UpdateConstant {
            path: "consts".into(),
            before: Some(json!([])),
            after: Some(json!([])),
        },
        DefinitionPatch::UpdateTemplate {
            name: "standard".into(),
            before: None,
            after: Some(json!({})),
        },
        DefinitionPatch::UpdateHook {
            moment: HookMoment::Exit,
            before: None,
            after: Some(json!({})),
        },
    ];
    let mut value = json!({"camel_case": {"value": 1}, "scalar": 1});

    // Act
    let inverses = patches
        .iter()
        .map(DefinitionPatch::inverse)
        .collect::<Result<Vec<_>, _>>()
        .expect("inverses");
    let set = DefinitionPatch::set_json_path(&mut value, "camelCase.value", Some(json!(2)));
    let remove = DefinitionPatch::set_json_path(&mut value, "camelCase.value", None);
    let empty = DefinitionPatch::set_json_path(&mut value, "", Some(json!(1)));
    let missing = DefinitionPatch::set_json_path(&mut value, "missing.value", Some(json!(1)));
    let scalar = DefinitionPatch::set_json_path(&mut value, "scalar.value", Some(json!(1)));

    // Assert
    assert_eq!(inverses.len(), patches.len());
    assert!(set.is_ok());
    assert!(remove.is_ok());
    assert!(empty.is_err());
    assert!(missing.is_err());
    assert!(scalar.is_err());
    assert_eq!(DefinitionPatch::snake("outputSchema"), "output_schema");
}
