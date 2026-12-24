use std::collections::{BTreeSet, HashMap};
use std::error::Error as StdError;
use std::iter::empty as IterEmpty;
use std::mem::take as MemTake;

use super::{NodeTracePolicy, WorkflowCircuitBreakerPolicy, WorkflowTracePolicy};
use crate::authoring::{AuthoringValidationOptions, DeferBuildError};
#[cfg(feature = "testing")]
use crate::testing::TestSession;
use crate::{
    AuthoringProfile, AuthoringProfileBuildOptions, Condition, DeferExpression, DeferRunOn,
    DeferSpec, DeferTarget, EdgeErrorFilter, HostOptions, MetricsPolicy, NodeHandle, Span,
    ValidationLevel, Workflow, WorkflowBuilder, all, any,
};
use flektor_plugin_sdk::json_schema::{SchemaLimits, SchemaValidator};
use flektor_runtime::composition::internal::{
    AuthoringFlowControl, BreakpointMode, CachePolicy, Capability, CircuitBreakerPolicy,
    CompletionPolicy, ConcurrencyControl, ConcurrencyScope, OnBudgetExhausted, OnFailure,
    OnMaxAttempts, OnRepeatLimit, OnSkip, OperationCatalog, OperationEntry, OperationLimits, Path,
    ProfileSelector, RepeatMode, RepeatPolicy, RetryPolicy, SimulationConfig, ValueExpr,
    WorkerSelector,
};
use serde_json::{Value, from_str, from_value, json};

use crate::authoring::DiagnosticSeverity;
use crate::authoring::Trace;
use crate::authoring_semantic;
use crate::host::LimitSet;
use flektor_contracts::ports::{EffectClass, EffectDeclaration};
use flektor_runtime::composition::internal::PathSegment;

fn catalog_with(names: &[&str]) -> OperationCatalog {
    OperationCatalog::new(
        "1.0.0",
        names
            .iter()
            .map(|name| OperationEntry {
                name: (*name).into(),
                input_schema: json!({"type": "object", "additionalProperties": true}),
                output_schema: json!({"type": "object"}),
                capabilities: BTreeSet::new(),
                effect: None,
                effect_variants: Default::default(),
                limits: OperationLimits::engine_defaults(),
            })
            .collect(),
    )
}

#[test]
fn generated_operation_authoring_schema_tracks_the_shared_catalog() {
    let catalog: Value = from_str(include_str!(
        "../../../../contracts/1.0.0/operation-catalog.json"
    ))
    .expect("shared operation catalog is valid JSON");
    let schema: Value = from_str(include_str!(
        "../../../../contracts/1.0.0/schemas/authoring-operations.schema.json"
    ))
    .expect("shared operation-specific schema is valid JSON");
    let operations = catalog["operations"]
        .as_array()
        .expect("catalog operations are an array");
    for operation in operations.iter().filter(|operation| {
        matches!(
            operation["name"].as_str(),
            Some("FLEKTOR.SQL:QUERY" | "FLEKTOR.SQL:EXECUTE" | "FLEKTOR.S3:GET")
        )
    }) {
        let result =
            SchemaValidator::compile_value(&operation["inputSchema"], SchemaLimits::default());
        assert!(result.is_ok(), "{}: {:?}", operation["name"], result.err());
    }
    let branches = schema["$defs"]["node"]["oneOf"]
        .as_array()
        .expect("derived node schema has operation branches");
    let catalog_names = operations
        .iter()
        .map(|operation| operation["name"].as_str().expect("operation name"))
        .collect::<BTreeSet<_>>();
    let schema_names = branches
        .iter()
        .map(|branch| {
            branch["properties"]["operation"]["const"]
                .as_str()
                .expect("schema operation discriminator")
        })
        .collect::<BTreeSet<_>>();

    assert_eq!(schema_names, catalog_names);
    assert_eq!(schema["x-flektor-catalog-digest"], catalog["digest"]);
}

fn example() -> (WorkflowBuilder, NodeHandle) {
    let mut w = Workflow::create("etl-ordenes");
    let input = w.input();
    let cargar = w
        .node_named("cargar", "acme.orders.fetch")
        .input([("date", input.field("date").expect("reference field"))]);
    let validar = w.node_named("validar", "core.validate").input([(
        "value",
        cargar.output().field("rows").expect("reference field"),
    )]);
    let escribir = w.node_named("escribir", "acme.warehouse.load").input([(
        "rows",
        validar.output().field("value").expect("reference field"),
    )]);
    w.edge(cargar.succeeded(), validar.clone());
    w.edge(validar.succeeded(), escribir);
    w.entry([cargar.clone()]);
    (w, cargar)
}

#[test]
fn example_emits_a_canonical_document_with_the_pinned_digest() {
    // Arrange
    let (w, _) = example();

    // Act
    let document = w.build().expect("example is structurally valid");
    let value = document.json();
    let digest = document.digest();
    let repeated_digest = document.digest();

    // Assert
    assert_eq!(value["apiVersion"], json!("1.0.0"));
    assert_eq!(value["workflow"]["id"], json!("etl-ordenes"));
    assert_eq!(value["workflow"]["entry"], json!(["cargar"]));
    assert_eq!(value["nodes"][1].get("triggers"), None);
    assert_eq!(
        value["edges"],
        json!([
            {"from": {"node": "cargar", "on": "succeeded"}, "to": "validar"},
            {"from": {"node": "validar", "on": "succeeded"}, "to": "escribir"}
        ])
    );
    assert_eq!(
        value["nodes"][1]["input"]["value"],
        json!("@node.cargar.output.rows")
    );
    assert_eq!(
        digest,
        "sha256:570fa6096a8db4be3a1bfa6b459a8b6bd9431992edbf136297b55df014576171"
    );
    assert_eq!(digest, repeated_digest);
}

#[test]
fn workflow_supports_the_shared_parse_and_builder_entry_points() {
    let json = r#"{"apiVersion":"1.0.0","workflow":{"id":"entrypoints","entry":["start"]},"nodes":[{"id":"start","operation":"core.mapping","input":{}}]}"#;

    let parsed_json = Workflow::from_json(json).expect("JSON workflow");
    let parsed_document = Workflow::parse(json.as_bytes()).expect("auto-detected workflow");
    let mut builder = Workflow::create("entrypoints");
    let start = builder.node_named("start", "core.mapping").handle();
    builder.entry([start]);
    let built = builder.build().expect("built workflow");

    assert_eq!(parsed_json.digest(), parsed_document.digest());
    assert_eq!(built.digest(), parsed_document.digest());

    let invalid_json = Workflow::from_json("apiVersion: 1.0.0\nworkflow: {}\n");
    let report = invalid_json.expect_err("JSON entry point rejects YAML source");
    let standard_error: &dyn StdError = &report;
    assert!(standard_error.to_string().contains("diagnostic"));

    #[cfg(feature = "yaml")]
    {
        let parsed_yaml = Workflow::from_yaml(
            "apiVersion: 1.0.0\nworkflow:\n  id: entrypoints\n  entry: [start]\nnodes:\n  - id: start\n    operation: core.mapping\n    input: {}\n",
        )
        .expect("YAML workflow");
        assert_eq!(parsed_yaml.digest(), parsed_document.digest());
    }
}

#[test]
fn weighted_edge_builder_emits_a_canonical_any_menu() {
    let mut workflow = Workflow::create("weighted");
    let start = workflow.node_named("start", "core.mapping").handle();
    let canary = workflow.node_named("canary", "core.mapping").handle();
    let standard = workflow.node_named("standard", "core.mapping").handle();
    workflow.edge_weighted(start.succeeded(), [(canary, 10), (standard, 90)]);
    workflow.entry([start]);

    let value = workflow.build().expect("weighted document").json();

    assert_eq!(
        value["edges"],
        json!([{
            "from": {"node": "start", "on": "succeeded"},
            "to": {
                "any": [
                    {"node": "canary", "weight": 10},
                    {"node": "standard", "weight": 90}
                ],
                "select": "weighted"
            }
        }])
    );
}

#[test]
fn workflow_call_binding_builder_emits_nested_input_and_output_maps() {
    let mut workflow = Workflow::create("parent");
    let call = workflow.workflow_call_with_bindings(
        "call",
        "child",
        Some("1.0.0"),
        None,
        [("found", workflow.input().field("found").expect("field"))],
        [(
            "result",
            ValueExpr::Literal(json!("@node.call.output.value")),
        )],
        true,
    );
    workflow.entry([call]);

    let value = workflow.build().expect("workflow document").json();

    assert_eq!(
        value["nodes"][0]["input"],
        json!({
            "workflowId": "child",
            "version": "1.0.0",
            "input": {"map": {"found": "@event.found"}},
            "output": {"map": {"result": "@node.call.output.value"}},
            "bindVariables": true
        })
    );
}

#[test]
fn generic_graph_node_can_author_continue_as_new_without_sdk_semantics() {
    // Arrange
    let mut workflow = Workflow::create("continue-as-new");
    let restart = workflow
        .node_named("restart", "core.continue_as_new")
        .input([
            ("event", ValueExpr::Literal(json!({}))),
            ("carry_state", ValueExpr::Literal(json!([]))),
        ]);
    workflow.entry([restart]);

    // Act
    let document = workflow.build().expect("document is valid").json();

    // Assert
    assert_eq!(
        document["nodes"][0]["operation"],
        json!("core.continue_as_new")
    );
    assert_eq!(document["nodes"][0]["input"]["event"], json!({}));
    assert_eq!(document["nodes"][0]["input"]["carry_state"], json!([]));
}

#[test]
fn tool_builder_serializes_a_pinned_tool_without_changing_the_api_version() {
    let mut workflow = Workflow::create("tooling");
    workflow.tool(
        "jq",
        "jq@1.7.1#sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
    );
    let node = workflow.node("core.mapping").handle();
    workflow.entry([node]);

    let document = workflow.build().expect("document");

    assert_eq!(document.json()["apiVersion"], json!("1.0.0"));
    assert_eq!(
        document.json()["tools"]["jq"],
        json!("jq@1.7.1#sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
    );
}

#[test]
fn tool_builder_rejects_an_unpinned_tool() {
    let mut workflow = Workflow::create("tooling");
    workflow.tool("jq", "jq@latest");
    let node = workflow.node("core.mapping").handle();
    workflow.entry([node]);

    let report = workflow.validate();

    assert!(!report.valid());
    assert!(
        report.diagnostics.iter().any(|diagnostic| {
            diagnostic.code == "invalid_document" && diagnostic.path == "tools"
        })
    );
}

#[test]
fn node_builder_emits_hermetic_activity_posture() {
    let mut workflow = Workflow::create("hermetic");
    let node = workflow.node("core.mapping").hermetic(true).handle();
    workflow.entry([node]);

    let document = workflow.build().expect("document");

    assert_eq!(document.json()["nodes"][0]["hermetic"], json!(true));
}

fn path_from_wire(path: &str) -> Path {
    let mut segments = Vec::new();
    let mut current = String::new();
    for char in path.chars() {
        match char {
            '[' => {
                if !current.is_empty() {
                    segments.push(PathSegment::Key(MemTake(&mut current)));
                }
            }
            ']' => {
                segments.push(PathSegment::Index(current.parse().expect("index segment")));
                current.clear();
            }
            '.' if current.is_empty() => {}
            other => current.push(other),
        }
    }
    if !current.is_empty() {
        segments.push(PathSegment::Key(current));
    }
    let mut built = Path::new();
    for segment in segments {
        built = match segment {
            PathSegment::Key(key) => built.key(key),
            PathSegment::Index(index) => built.index(index),
        };
    }
    built
}

fn expression_from_reference(reference: &str) -> ValueExpr {
    if let Some(tail) = reference.strip_prefix("@event.") {
        return ValueExpr::InputRef(path_from_wire(tail));
    }
    if let Some(tail) = reference.strip_prefix("@node.") {
        let marker = ".output.";
        let index = tail.find(marker).expect("output marker");
        let node = &tail[..index];
        let path = &tail[index + marker.len()..];
        return ValueExpr::OutputRef {
            node: node.to_string(),
            path: path_from_wire(path),
        };
    }
    panic!("unsupported reference: {reference}");
}

fn expression_from_value(value: &serde_json::Value) -> ValueExpr {
    match value {
        serde_json::Value::String(text) if text.starts_with('@') => expression_from_reference(text),
        other => ValueExpr::Literal(other.clone()),
    }
}

fn condition_from_value(
    value: Option<&serde_json::Value>,
    handles: &HashMap<String, NodeHandle>,
) -> Option<Condition> {
    let value = value?;
    match value {
        serde_json::Value::Null => None,
        serde_json::Value::String(text) => {
            let Some(index) = text.rfind('.') else {
                let handle = handles.get(text).expect("declared handle");
                return Some(handle.succeeded());
            };
            let node = &text[..index];
            let status = &text[index + 1..];
            let handle = handles.get(node).expect("declared handle");
            match status {
                "succeeded" => Some(handle.succeeded()),
                "failed" => Some(handle.failed()),
                _ => Some(handle.skipped()),
            }
        }
        serde_json::Value::Object(object) => {
            if let Some(node) = object.get("node").and_then(serde_json::Value::as_str) {
                let handle = handles.get(node).expect("declared handle");
                return match object.get("on").and_then(serde_json::Value::as_str) {
                    Some("failed") => Some(handle.failed()),
                    Some("skipped") => Some(handle.skipped()),
                    _ => Some(handle.succeeded()),
                };
            }
            if let Some(children) = object.get("all").and_then(serde_json::Value::as_array) {
                return Some(all(children
                    .iter()
                    .map(|child| {
                        condition_from_value(Some(child), handles).expect("child condition")
                    })
                    .collect()));
            }
            if let Some(children) = object.get("any").and_then(serde_json::Value::as_array) {
                return Some(any(children
                    .iter()
                    .map(|child| {
                        condition_from_value(Some(child), handles).expect("child condition")
                    })
                    .collect()));
            }
            None
        }
        _ => None,
    }
}

fn from_declaration(case: &serde_json::Value) -> WorkflowBuilder {
    let declaration = &case["declaration"];
    let mut w = Workflow::create(declaration["workflow"].as_str().expect("workflow id"));
    let mut handles = HashMap::new();
    for raw in declaration["nodes"].as_array().expect("nodes") {
        let id = raw["id"].as_str().expect("node id").to_string();
        let builder = w.node_named(&id, raw["operation"].as_str().expect("operation"));
        let handle = if let Some(inputs) = raw.get("input").and_then(serde_json::Value::as_object) {
            let fields = inputs
                .iter()
                .map(|(key, value)| (key.as_str(), expression_from_value(value)))
                .collect::<Vec<_>>();
            builder.input(fields)
        } else {
            builder.handle()
        };
        handles.insert(id, handle);
    }
    let mut incoming = BTreeSet::new();
    if let Some(edges) = declaration
        .get("edges")
        .and_then(serde_json::Value::as_array)
    {
        for edge in edges {
            let from =
                condition_from_value(edge.get("from"), &handles).expect("edge source condition");
            let to = edge["to"].as_str().expect("edge target");
            let target = handles.get(to).expect("declared edge target");
            w.edge(from, target.clone());
            incoming.insert(to.to_string());
        }
    }
    let entry = declaration
        .get("entry")
        .and_then(serde_json::Value::as_array)
        .map(|entries| {
            entries
                .iter()
                .map(|entry| handles[entry.as_str().expect("entry id")].clone())
                .collect::<Vec<_>>()
        })
        .unwrap_or_else(|| {
            declaration["nodes"]
                .as_array()
                .expect("nodes")
                .iter()
                .filter(|raw| !incoming.contains(raw["id"].as_str().expect("node id")))
                .map(|raw| handles[raw["id"].as_str().expect("node id")].clone())
                .collect::<Vec<_>>()
        });
    w.entry(entry);
    w
}

fn fixture_cases() -> Vec<serde_json::Value> {
    vec![
        json!({
            "id": "etl-tres-nodos",
            "declaration": {
                "workflow": "etl-tres-nodos",
                "nodes": [
                    {"id": "fetch", "operation": "acme.orders.fetch"},
                    {"id": "validate", "operation": "core.validate"},
                    {"id": "load", "operation": "acme.warehouse.load"}
                ],
                "edges": [
                    {"from": "fetch", "to": "validate"},
                    {"from": "validate", "to": "load"}
                ]
            },
            "expectedDigest": "sha256:6e136f3947b2d7239aacb26927d37c19602814f162e3c7434be58d65365aec5d"
        }),
        json!({
            "id": "etl-dos-entradas",
            "declaration": {
                "workflow": "etl-dos-entradas",
                "nodes": [
                    {"id": "orders", "operation": "acme.orders.fetch"},
                    {"id": "customers", "operation": "acme.customers.fetch"}
                ]
            },
            "expectedDigest": "sha256:8be39531275e6a98d2aa7617801bb8db893f3d5be0edcbdf6e8230505d03715e"
        }),
    ]
}

#[test]
fn conformance_fixture_cases_emit_the_expected_digests() {
    // Arrange
    let cases = fixture_cases();

    // Act
    let ids = cases
        .iter()
        .map(|case| case["id"].as_str().expect("case id"))
        .collect::<Vec<_>>();
    let digests = cases
        .iter()
        .map(|case| {
            (
                case["id"].as_str().expect("case id"),
                from_declaration(case)
                    .build()
                    .expect("fixture declaration is valid")
                    .digest(),
                case["expectedDigest"].as_str().expect("expected digest"),
            )
        })
        .collect::<Vec<_>>();

    // Assert
    assert_eq!(ids, vec!["etl-tres-nodos", "etl-dos-entradas"]);
    for (id, digest, expected) in digests {
        assert_eq!(digest, expected, "case {id}");
    }
}

#[test]
fn derived_identity_uses_the_last_segment() {
    // Arrange
    let mut w = Workflow::create("derived");
    let handle = w.node("acme.psp.charges").handle();
    w.entry([handle]);

    // Act
    let document = w.build().expect("valid");

    // Assert
    assert_eq!(document.workflow().nodes[0].id, "charges");
    assert_eq!(document.workflow().workflow.entry, vec!["charges"]);
}

#[test]
fn a_collision_is_a_construction_error_without_autonumbering() {
    // Arrange
    let mut w = Workflow::create("collision");
    let first = w.node("acme.psp.charges").handle();
    let second = w.node("acme.psp.charges").handle();
    w.entry([first, second]);

    // Act
    let report = w.validate();
    let document_result = w.build();
    let node_count = w.nodes.len();

    // Assert
    assert!(!report.valid());
    assert_eq!(
        report
            .diagnostics
            .iter()
            .filter(|diagnostic| diagnostic.code == "duplicate_node_id")
            .count(),
        1
    );
    assert!(document_result.is_err());
    assert_eq!(node_count, 2);
}

#[test]
fn validation_declares_structural_only_without_a_catalog() {
    // Arrange
    let (w, _) = example();

    // Act
    let report = w.validate();
    let catalog = catalog_with(&["core.validate", "acme.warehouse.load"]);
    let catalog_report = w.validate_with(&catalog);

    // Assert
    assert!(report.structural_only);
    assert!(report.valid());
    assert!(!catalog_report.structural_only);
    assert!(
        catalog_report
            .diagnostics
            .iter()
            .any(|diagnostic| diagnostic.code == "unknown_operation"
                && diagnostic.subject.as_deref() == Some("acme.orders.fetch"))
    );
}

#[test]
fn semantic_validation_reports_safe_expression_and_reference_diagnostics() {
    let bytes = br#"{
          "apiVersion":"1.0.0",
          "workflow":{"id":"semantic-check","entry":["start"]},
          "nodes":[{
            "id":"start",
            "operation":"core.mapping",
            "input":{
              "prefix":"@evnt.value",
              "operator":{"$ad":[1,2]},
              "scope":"@error.code",
              "missing":"@node.missing.output.value",
              "self":"@node.start.output.value",
              "private":"USER_VALUE_SENTINEL"
            }
          }]
        }"#;

    let report = Workflow::validate_semantic_bytes(bytes, None);
    let codes = report
        .diagnostics
        .iter()
        .map(|diagnostic| diagnostic.code.as_str())
        .collect::<BTreeSet<_>>();

    assert_eq!(
        report.levels_run,
        vec![
            ValidationLevel::Structural,
            ValidationLevel::Catalog,
            ValidationLevel::Semantic,
        ]
    );
    assert!(codes.contains("unknown_reference_prefix"));
    assert!(codes.contains("unknown_expression_operator"));
    assert!(codes.contains("forbidden_reference"));
    assert!(codes.contains("unresolved_reference"));
    assert!(codes.contains("node_reference_order"));
    assert!(report.diagnostics.iter().any(|diagnostic| {
        diagnostic.code == "unknown_reference_prefix"
            && diagnostic.suggestions.iter().any(|name| name == "@event")
            && diagnostic.docs.as_deref() == Some("features/03#reference-values")
    }));
    assert!(report.diagnostics.iter().all(|diagnostic| {
        !diagnostic
            .reference
            .as_deref()
            .is_some_and(|value| value.contains("USER_VALUE_SENTINEL"))
            && !diagnostic
                .actual
                .as_deref()
                .is_some_and(|value| value.contains("USER_VALUE_SENTINEL"))
    }));
}

#[test]
fn semantic_validation_checks_catalog_schemas_profiles_and_edge_outcomes() {
    let profile = AuthoringProfile::new(["orders"], ["billing"]);
    let workflow = Workflow::from_json(
        r#"{
          "apiVersion":"1.0.0",
          "workflow":{"id":"semantic-profile","entry":["start"]},
          "nodes":[
            {"id":"start","operation":"core.mapping","input":{"binding":"@config.ordres.url","secret":"@secret.biling"}},
            {"id":"delay","operation":"core.delay","input":{}}
          ]
        }"#,
    )
    .expect("structurally valid profile fixture");
    let report = workflow.validate_semantic_with_profile(Some(&profile));
    let diagnostics = report
        .diagnostics
        .iter()
        .map(|diagnostic| (diagnostic.code.as_str(), diagnostic.path.as_str()))
        .collect::<BTreeSet<_>>();

    assert!(diagnostics.contains(&("unknown_binding_name", "nodes[0].input.binding")));
    assert!(diagnostics.contains(&("unknown_secret_name", "nodes[0].input.secret")));
    assert!(diagnostics.contains(&("operation_input_mismatch", "nodes[1].input")));
    let invalid_outcome = Workflow::from_json(
        r#"{
          "apiVersion":"1.0.0",
          "workflow":{"id":"edge-outcome","entry":["start"]},
          "nodes":[{"id":"start","operation":"core.mapping"}],
          "edges":[{"from":{"node":"start","on":"succeed"},"to":"start"}]
        }"#,
    )
    .expect_err("unknown edge outcome is rejected");
    assert!(invalid_outcome.diagnostics.iter().any(|diagnostic| {
        diagnostic.code == "invalid_edge_outcome"
            && diagnostic.path == "edges[0].from.on"
            && diagnostic
                .suggestions
                .iter()
                .any(|name| name == "succeeded")
    }));
}

#[test]
fn authoring_profile_default_preserves_legacy_wire_shape() {
    assert_eq!(
        serde_json::to_value(AuthoringProfile::default()).expect("default profile serializes"),
        json!({"bindings": [], "secrets": []})
    );
}

#[test]
fn semantic_validation_accepts_any_terminal_output_and_checks_an_http_response() {
    // Arrange
    let errors = |input: Value| {
        let workflow = Workflow::from_json(
            &json!({
                "apiVersion": "1.0.0",
                "workflow": {"id": "terminal-output", "entry": ["finish"]},
                "nodes": [{"id": "finish", "operation": "core.end", "input": input}]
            })
            .to_string(),
        )
        .expect("structurally valid terminal fixture");
        workflow
            .validate_semantic_with_profile(None)
            .diagnostics
            .into_iter()
            .filter(|diagnostic| diagnostic.severity == Some(DiagnosticSeverity::Error))
            .map(|diagnostic| (diagnostic.code, diagnostic.path))
            .collect::<Vec<_>>()
    };

    // Act
    let business_output = errors(json!({"orderId": "@event.orderId", "status": "processed"}));
    let business_kind = errors(json!({"kind": "gold", "payload": [1, 2]}));
    let http = errors(json!({"kind": "http", "statusCode": 204}));
    let invalid_http = errors(json!({"kind": "http", "statusCode": 99}));

    // Assert
    assert!(business_output.is_empty(), "{business_output:?}");
    assert!(business_kind.is_empty(), "{business_kind:?}");
    assert!(http.is_empty(), "{http:?}");
    assert_eq!(
        invalid_http,
        [(
            "operation_input_mismatch".to_owned(),
            "nodes[0].input.statusCode".to_owned()
        )]
    );
}

#[test]
fn host_options_authoring_profile_keeps_only_names_limits_and_selected_origins() {
    let mut options = HostOptions::default();
    options.security.token = Some("host-token-value-sentinel".into());
    options.listener.port_bridge_token = Some("bridge-token-value-sentinel".into());
    options.security.egress_origins =
        vec!["https://api.example/private/path?token=egress-value-sentinel".into()];
    options.plugins.connector_profile = Some(
        from_value(json!({
            "contractVersion": "1.1.0",
            "providerSettings": {
                "flektor-sql": {
                    "connectionProfiles": {
                        "orders-database": {"dsn": "dsn-value-sentinel"}
                    }
                },
                "flektor-messaging-kafka": {
                    "bindings": {
                        "orders-resource": {
                            "bootstrapServers": ["broker-value-sentinel"],
                            "security": {"password": "password-value-sentinel"},
                            "subscriptions": {
                                "orders-created": {
                                    "topic": "topic-value-sentinel",
                                    "groupId": "group-value-sentinel"
                                }
                            }
                        }
                    }
                }
            }
        }))
        .expect("connector profile fixture is valid"),
    );
    let limits = LimitSet {
        document_bytes: 4096,
        max_depth: 32,
        ..LimitSet::default()
    };
    options.limits.limits.runtime_limits = Some(limits);

    let catalog: Value = from_str(include_str!(
        "../../../../contracts/1.0.0/operation-catalog.json"
    ))
    .expect("shared operation catalog is valid JSON");
    let build = AuthoringProfileBuildOptions::new(
        catalog["digest"]
            .as_str()
            .expect("catalog digest")
            .to_owned(),
    )
    .with_operations(["core.mapping"])
    .with_secret_aliases(["payments-token"])
    .with_max_nodes(64)
    .with_built_at("2026-11-22T12:00:00Z");
    let profile = AuthoringProfile::from_host_options(&options, build)
        .expect("Host names project to an authoring profile");
    let serialized = serde_json::to_string(&profile).expect("profile is serializable");

    assert_eq!(profile.version(), Some("1.0.0"));
    assert_eq!(profile.catalog_digest(), catalog["digest"].as_str());
    assert_eq!(
        profile.connection_profiles()["flektor-sql"],
        BTreeSet::from(["orders-database".to_owned()])
    );
    let messaging = profile.messaging().expect("messaging names are present");
    assert_eq!(
        messaging.resources(),
        &BTreeSet::from(["orders-resource".into()])
    );
    assert_eq!(
        messaging.subscriptions()["orders-resource"],
        BTreeSet::from(["orders-created".to_owned()])
    );
    assert_eq!(
        profile.egress().map(|egress| egress.origin_count()),
        Some(1)
    );
    assert_eq!(
        profile.egress().map(|egress| egress.origins_included()),
        Some(false)
    );
    assert_eq!(
        profile.limits().and_then(|limits| limits.document_bytes()),
        Some(4096)
    );
    assert_eq!(profile.limits().and_then(|limits| limits.nodes()), Some(64));
    assert_eq!(profile.limits().and_then(|limits| limits.depth()), Some(32));
    for sentinel in [
        "host-token-value-sentinel",
        "bridge-token-value-sentinel",
        "dsn-value-sentinel",
        "broker-value-sentinel",
        "password-value-sentinel",
        "topic-value-sentinel",
        "group-value-sentinel",
        "egress-value-sentinel",
    ] {
        assert!(!serialized.contains(sentinel));
    }

    let selected = AuthoringProfile::from_host_options(
        &options,
        AuthoringProfileBuildOptions::new(
            catalog["digest"]
                .as_str()
                .expect("catalog digest")
                .to_owned(),
        )
        .with_egress_origins(),
    )
    .expect("opt-in origin projection is valid");
    assert_eq!(
        selected
            .egress()
            .expect("egress profile is present")
            .allowed_origins(),
        &BTreeSet::from(["https://api.example".to_owned()])
    );
}

#[test]
fn semantic_validation_reports_each_authoring_profile_restriction() {
    let catalog: Value = from_str(include_str!(
        "../../../../contracts/1.0.0/operation-catalog.json"
    ))
    .expect("shared operation catalog is valid JSON");
    let profile = AuthoringProfile::builder(
        catalog["digest"]
            .as_str()
            .expect("catalog digest")
            .to_owned(),
    )
    .operations([
        "FLEKTOR.SQL:QUERY",
        "FLEKTOR.MESSAGING:PUBLISH",
        "FLEKTOR.MESSAGING:CONSUME_WINDOW",
        "FLEKTOR.S3:GET",
    ])
    .connection_profile("flektor-sql", "known-db")
    .connection_profile("flektor-s3", "other-db")
    .messaging_resource("known-resource")
    .messaging_subscription("known-resource", "known-subscription")
    .secret_aliases(["known-secret"])
    .egress(1, Some(["https://allowed.example"]))
    .build();
    let document = json!({
        "apiVersion": "1.0.0",
        "workflow": {
            "id": "profile-restrictions",
            "entry": ["disabled", "sql", "publish", "consume", "s3"]
        },
        "nodes": [
            {"id":"disabled", "operation":"core.mapping", "input":{}},
            {"id":"sql", "operation":"FLEKTOR.SQL:QUERY", "input":{
                "connectionProfile":"other-db", "driverProfile":"postgres", "statement":"SELECT 1"
            }},
            {"id":"publish", "operation":"FLEKTOR.MESSAGING:PUBLISH", "input":{
                "resource":"unknown-resource", "destination":"orders", "payload":{}
            }},
            {"id":"consume", "operation":"FLEKTOR.MESSAGING:CONSUME_WINDOW", "input":{
                "subscription":"unknown-subscription", "max_messages":1, "max_bytes":1, "max_wait_ms":1
            }},
            {"id":"s3", "operation":"FLEKTOR.S3:GET", "input":{
                "bucket":"archive", "key":"report.csv", "accessKeyId":"@secret.missing",
                "secretAccessKey":"@secret.missing", "endpoint":"https://blocked.example/private"
            }}
        ]
    });
    let workflow = Workflow::from_json(&document.to_string())
        .expect("profile restriction fixture is structurally valid");
    let report = workflow.validate_semantic_with_profile(Some(&profile));
    let diagnostics = report
        .diagnostics
        .iter()
        .map(|diagnostic| (diagnostic.code.as_str(), diagnostic.path.as_str()))
        .collect::<BTreeSet<_>>();

    for expected in [
        ("operation_not_enabled", "nodes[0].operation"),
        (
            "unknown_connection_profile",
            "nodes[1].input.connectionProfile",
        ),
        ("unknown_messaging_resource", "nodes[2].input.resource"),
        (
            "unknown_messaging_subscription",
            "nodes[3].input.subscription",
        ),
        ("unknown_secret_name", "nodes[4].input.accessKeyId"),
        ("origin_not_allowed", "nodes[4].input.endpoint"),
    ] {
        assert!(diagnostics.contains(&expected), "missing {expected:?}");
    }
    let serialized_diagnostics =
        serde_json::to_string(&report.diagnostics).expect("diagnostics serialize");
    assert!(!serialized_diagnostics.contains("other-db"));
}

#[test]
fn semantic_preflight_checks_at_least_once_retry_acknowledgement() {
    let catalog = OperationCatalog::new(
        "1.0.0",
        vec![OperationEntry {
            name: "acme.write".into(),
            input_schema: json!({"type": "object", "additionalProperties": true}),
            output_schema: json!({"type": "object"}),
            capabilities: BTreeSet::new(),
            effect: Some(EffectDeclaration::fixed(EffectClass::AtLeastOnce)),
            effect_variants: Default::default(),
            limits: OperationLimits::engine_defaults(),
        }],
    );
    let retries = RetryPolicy {
        max_attempts: 2,
        backoff_ms: 10,
        max_backoff_ms: None,
        backoff_multiplier: None,
        retry_on: None,
        on_max_attempts: OnMaxAttempts::Pause,
        max_next_delay_ms: None,
        expiration_ms: None,
        non_retryable: None,
        retry_if: None,
    };

    let mut unsafe_workflow = Workflow::create("unsafe-effect");
    let write = unsafe_workflow
        .node_named("write", "acme.write")
        .retries(retries.clone())
        .compensate_with("undo")
        .handle();
    unsafe_workflow.entry([write]);
    let rejected = unsafe_workflow.validate_with(&catalog);
    assert!(!rejected.valid());
    assert!(rejected.diagnostics.iter().any(|diagnostic| {
        diagnostic.code == "effect_retry_unsafe"
            && diagnostic.severity == Some(DiagnosticSeverity::Error)
    }));

    let mut acknowledged_workflow = Workflow::create("acknowledged-effect");
    let write = acknowledged_workflow
        .node_named("write", "acme.write")
        .retries(retries)
        .acknowledge_duplicate_effects()
        .handle();
    acknowledged_workflow.entry([write]);
    let accepted = acknowledged_workflow.validate_with(&catalog);
    assert!(accepted.valid(), "{:?}", accepted.diagnostics);
}

#[test]
fn semantic_preflight_warns_when_at_least_once_has_no_retry_policy() {
    let catalog = OperationCatalog::new(
        "1.0.0",
        vec![OperationEntry {
            name: "acme.write".into(),
            input_schema: json!({"type": "object", "additionalProperties": true}),
            output_schema: json!({"type": "object"}),
            capabilities: BTreeSet::new(),
            effect: Some(EffectDeclaration::fixed(EffectClass::AtLeastOnce)),
            effect_variants: Default::default(),
            limits: OperationLimits::engine_defaults(),
        }],
    );
    let mut workflow = Workflow::create("redelivery-warning");
    let write = workflow.node_named("write", "acme.write").handle();
    workflow.entry([write]);

    let report = workflow.validate_with(&catalog);
    assert!(report.valid());
    assert!(report.diagnostics.iter().any(|diagnostic| {
        diagnostic.code == "effect_redelivery_possible"
            && diagnostic.severity == Some(DiagnosticSeverity::Warning)
    }));
}

#[test]
fn authoring_builder_serializes_costly_subject_call_annotation() {
    let mut workflow = Workflow::create("costly-call");
    let call = workflow
        .node_named("bureau", "acme.bureau.lookup")
        .costly_subject_call(true)
        .handle();
    workflow.entry([call]);

    let document = workflow.build().expect("valid workflow").json();

    assert_eq!(document["nodes"][0]["costlySubjectCall"], json!(true));
    assert_eq!(document["nodes"][0]["input"].get("costlySubjectCall"), None);
}

#[test]
fn missing_entry_and_foreign_handle_are_structural() {
    // Arrange
    let mut w = Workflow::create("empty");
    let _ = w.node_named("only", "core.mapping").handle();
    let mut other = Workflow::create("other");
    let foreign = other.node_named("foreign", "core.mapping").handle();
    let mut w2 = Workflow::create("target");
    w2.entry([foreign]);

    // Act
    let report = w.validate();
    let foreign_report = w2.validate();

    // Assert
    assert!(
        report
            .diagnostics
            .iter()
            .any(|diagnostic| diagnostic.code == "missing_entry")
    );
    assert!(
        foreign_report
            .diagnostics
            .iter()
            .any(|diagnostic| diagnostic.code == "foreign_handle")
    );
}

#[test]
fn foreign_handles_in_conditions_are_rejected() {
    // Arrange
    let mut other = Workflow::create("other");
    let foreign = other.node_named("foreign", "core.mapping").handle();
    let mut w = Workflow::create("target");
    let node = w.node_named("local", "core.mapping").handle();
    w.edge(foreign.succeeded(), node.clone());
    w.entry([node]);

    // Act
    let report = w.validate();

    // Assert
    assert!(
        report
            .diagnostics
            .iter()
            .any(|diagnostic| diagnostic.code == "foreign_handle")
    );
}

#[test]
fn unresolved_references_are_reported_with_path_and_subject() {
    // Arrange
    let bytes = br#"{"apiVersion":"1.0.0","workflow":{"id":"w","entry":["a"]},"nodes":[{"id":"a","operation":"core.mapping","input":{"x":"@node.missing.output.v"}}]}"#;

    // Act
    let report = Workflow::parse(bytes).expect_err("unresolved reference");

    // Assert
    assert_eq!(report.diagnostics[0].code, "unresolved_reference");
    assert_eq!(report.diagnostics[0].path, "nodes[0].input.x");
    assert_eq!(report.diagnostics[0].subject.as_deref(), Some("missing"));
}

#[test]
fn node_cache_references_resolve_declared_nodes() {
    let bytes = br#"{"apiVersion":"1.0.0","workflow":{"id":"w","entry":["cached"]},"nodes":[{"id":"cached","operation":"core.mapping","input":{}},{"id":"response","operation":"core.mapping","input":{"cacheHit":"@node.cached.cache.hit"}}]}"#;

    let workflow = Workflow::parse(bytes).expect("declared node cache reference");

    assert_eq!(workflow.workflow().nodes.len(), 2);
}

#[test]
fn unknown_field_is_an_invalid_document_diagnostic() {
    // Arrange
    let bytes = br#"{"apiVersion":"1.0.0","workflow":{"id":"w","entry":["a"]},"nodes":[{"id":"a","operation":"core.mapping","input":{},"unexpected":true}]}"#;

    // Act
    let report = Workflow::parse(bytes).expect_err("unknown field");

    // Assert
    assert_eq!(report.diagnostics[0].code, "invalid_document");
}

#[test]
fn diagnostics_are_sorted_deterministically_by_path_then_code() {
    // Arrange
    let mut w = Workflow::create("order");
    let a = w.node("acme.alpha").handle();
    let b = w.node("acme.beta").handle();
    let c = w.node("acme.alpha").handle();
    w.entry([a, b, c]);

    // Act
    let first = w.validate();
    let second = w.validate();
    let paths = first
        .diagnostics
        .iter()
        .map(|diagnostic| diagnostic.path.clone())
        .collect::<Vec<_>>();
    let mut sorted = paths.clone();
    sorted.sort();

    // Assert
    assert_eq!(first, second);
    assert_eq!(paths, sorted);
}

#[test]
fn invalid_document_returns_all_sorted_diagnostics_as_a_validation_report() {
    // Arrange
    let bytes = br#"{"apiVersion":"1.0.0","workflow":{"id":"w","entry":[]},"nodes":[{"id":"a","operation":"core.mapping","input":{"value":"@node.missing.output.result"}}]}"#;

    // Act
    let report = Workflow::parse(bytes).expect_err("invalid document report");

    // Assert
    assert!(!report.valid());
    assert!(report.structural_only);
    assert_eq!(report.diagnostics.len(), 2);
    assert_eq!(report.diagnostics[0].code, "unresolved_reference");
    assert_eq!(report.diagnostics[0].path, "nodes[0].input.value");
    assert_eq!(report.diagnostics[1].code, "missing_entry");
    assert_eq!(report.diagnostics[1].path, "workflow.entry");
}

#[test]
fn lexical_identifiers_avoid_rust_keywords() {
    // Arrange
    let identifiers = [
        "workflow",
        "node",
        "node_named",
        "input",
        "edges",
        "entry",
        "document",
        "validate",
        "output",
        "succeeded",
        "failed",
        "skipped",
        "all",
        "any",
        "timeout",
        "retries",
        "cache",
        "repeat",
        "simulation",
    ];
    let keywords = [
        "as", "break", "const", "continue", "crate", "else", "enum", "extern", "false", "fn",
        "for", "if", "impl", "in", "let", "loop", "match", "mod", "move", "mut", "pub", "ref",
        "return", "self", "Self", "static", "struct", "super", "trait", "true", "type", "unsafe",
        "use", "where", "while", "async", "await", "dyn",
    ];

    // Act
    let collision = identifiers
        .iter()
        .find(|identifier| keywords.contains(identifier));

    // Assert
    assert!(
        collision.is_none(),
        "found keyword collision: {collision:?}"
    );
}

#[test]
fn selectors_travel_but_their_satisfaction_does_not() {
    // Arrange
    let mut w = Workflow::create("selectors");
    w.placement(WorkerSelector {
        required_capabilities: BTreeSet::from([Capability::new("gpu").expect("capability")]),
        ..WorkerSelector::default()
    })
    .queue("high")
    .runtime_profile(ProfileSelector::new("training"));
    let node = w.node_named("train", "acme.train").handle();
    w.entry([node]);

    // Act
    let value = w.build().expect("valid").json();

    // Assert
    assert_eq!(value["workflow"]["queue"], json!("high"));
    assert!(value["workflow"]["placement"]["requiredCapabilities"].is_array());
    assert!(value["workflow"]["runtimeProfile"].is_object());
}

#[test]
fn coverage_walks_the_document_fields() {
    // Arrange
    let mut w = Workflow::create("coverage");
    let input = w.input();
    w.name("Coverage")
        .input_schema(json!({"type": "object"}))
        .output_schema(json!({"type": "object", "properties": {"ok": {"type": "boolean"}}}))
        .sensitive_data(vec!["token".into()])
        .completion_policy(CompletionPolicy::FirstTerminal)
        .response_node("run")
        .output_mode("value")
        .metrics(MetricsPolicy::default())
        .workflow_circuit_breaker(WorkflowCircuitBreakerPolicy::default())
        .runtime_profile(ProfileSelector::new("profile"))
        .placement(WorkerSelector::default())
        .queue("high")
        .decision_budget_ms(100)
        .timeout_ms(60_000)
        .on_budget_exhausted(OnBudgetExhausted::Fail)
        .trace(WorkflowTracePolicy {
            attributes: Some(
                json!({"span": "wf"})
                    .as_object()
                    .expect("attributes")
                    .clone(),
            ),
            ..WorkflowTracePolicy::default()
        })
        .constant("BASE_URL", json!("https://example.com"));
    let first = w.node_named("first", "core.mapping").handle();
    let run = w
        .node_named("run", "acme.orders.fetch")
        .breakpoint(BreakpointMode::Exhausted)
        .timeout(1000)
        .retries(RetryPolicy {
            max_attempts: 2,
            backoff_ms: 10,
            max_backoff_ms: None,
            backoff_multiplier: None,
            retry_on: None,
            on_max_attempts: OnMaxAttempts::Pause,
            max_next_delay_ms: None,
            expiration_ms: None,
            non_retryable: None,
            retry_if: None,
        })
        .cache(CachePolicy {
            key: json!("k"),
            ttl_seconds: Some(60),
            condition: None,
            scope: None,
            namespace: None,
            on_error: None,
            max_value_bytes: None,
            store_when: None,
            expires_at: None,
            max_ttl_seconds: None,
            lookup_when: None,
            single_flight: None,
        })
        .circuit_breaker(CircuitBreakerPolicy {
            group: "g".into(),
            threshold: 3,
            open_for_ms: 1000,
            key: None,
        })
        .compensate_with("undo")
        .on_failure(OnFailure::Continue)
        .on_skip(OnSkip::Continue)
        .repeat(RepeatPolicy {
            mode: RepeatMode::While,
            condition: json!({"$eq": ["@node.run.output.done", false]})
                .as_object()
                .expect("object")
                .clone(),
            interval_ms: 100,
            backoff_multiplier: None,
            max_interval_ms: None,
            limit: 3,
            on_limit: OnRepeatLimit::Fail,
            jitter: None,
        })
        .precondition(input.clone().field("ok").expect("reference field"))
        .output_schema(json!({"type": "object"}))
        .placement(WorkerSelector::default())
        .trace(NodeTracePolicy {
            attributes: Some(
                json!({"span": "node"})
                    .as_object()
                    .expect("attributes")
                    .clone(),
            ),
            ..NodeTracePolicy::default()
        })
        .simulation(SimulationConfig {
            force_failure: false,
            failure_message: None,
            latency_ms: Some(10),
        })
        .input([("a", input)]);
    let manual_review = w.node_named("manual-review", "core.end").handle();
    w.edge(first.succeeded(), run.clone());
    w.edge_on_error(
        run.clone(),
        manual_review.clone(),
        EdgeErrorFilter {
            http_statuses: Some(vec![503]),
            error_codes: Some(vec!["NODE_TIMEOUT".into()]),
            transport_kinds: None,
            domain_codes: None,
        },
    );
    w.entry([first, run, manual_review]);

    // Act
    let value = w.build().expect("coverage document is valid").json();

    // Assert
    let workflow = &value["workflow"];
    for field in [
        "name",
        "inputSchema",
        "outputSchema",
        "sensitiveData",
        "completionPolicy",
        "responseNode",
        "outputMode",
        "metricsPolicy",
        "policies",
        "runtimeProfile",
        "placement",
        "queue",
        "decisionBudgetMs",
        "timeoutMs",
        "onBudgetExhausted",
        "trace",
    ] {
        assert!(
            workflow.get(field).is_some(),
            "workflow field {field} has no facade surface"
        );
    }
    assert!(value["edges"].is_array(), "edges have no facade surface");
    assert_eq!(value["edges"][1]["from"]["on"], json!("failed"));
    assert_eq!(value["edges"][1]["error"]["httpStatuses"], json!([503]));
    assert_eq!(
        value["edges"][1]["error"]["errorCodes"],
        json!(["NODE_TIMEOUT"])
    );
    let node = &value["nodes"][1];
    for field in [
        "id",
        "operation",
        "input",
        "breakpoint",
        "timeout",
        "retries",
        "cache",
        "circuitBreaker",
        "compensateWith",
        "onFailure",
        "onSkip",
        "repeat",
        "precondition",
        "outputSchema",
        "placement",
        "trace",
        "simulation",
    ] {
        assert!(
            node.get(field).is_some(),
            "node field {field} has no facade surface"
        );
    }
    assert_eq!(
        value["consts"],
        json!([{"BASE_URL": "https://example.com"}])
    );
    assert!(
        workflow.get("storePolicy").is_none(),
        "store_policy is host-owned"
    );
    assert!(
        workflow.get("eventSchema").is_none(),
        "event_schema is retired"
    );
    assert!(
        workflow.get("eventMapping").is_none(),
        "event_mapping is retired"
    );
    assert!(value.get("hooks").is_none(), "hooks are retired");
    assert!(
        value.get("nodeTemplates").is_none(),
        "node_templates are retired"
    );
}

#[test]
fn authoring_builder_serializes_typed_events_and_waits() {
    let mut workflow = Workflow::create("typed-orders");
    workflow.event(
        "order.created",
        json!({
            "type": "object",
            "properties": {"orderId": {"type": "string"}},
            "required": ["orderId"],
            "additionalProperties": false
        }),
    );
    let wait = workflow.wait_for("wait", "order.created", "order-42", 5_000);
    workflow.entry([wait]);

    let document = workflow.build().expect("typed document").json();

    assert_eq!(document["eventCatalog"]["revision"], json!("1"));
    assert_eq!(
        document["eventCatalog"]["events"]["order.created"]["name"],
        json!("order.created")
    );
    assert_eq!(
        document["nodes"][0]["input"]["eventName"],
        json!("order.created")
    );
    assert_eq!(
        document["nodes"][0]["input"]["correlationKey"],
        json!("order-42")
    );
}

#[test]
fn authoring_builder_serializes_flow_control() {
    let mut workflow = Workflow::create("flow-control");
    let node = workflow
        .node("core.mapping")
        .flow_control(AuthoringFlowControl {
            concurrency: Some(ConcurrencyControl {
                key: json!("customer"),
                limit: 2,
                scope: ConcurrencyScope::Trigger,
            }),
            ..AuthoringFlowControl::default()
        })
        .handle();
    workflow.entry([node]);

    let document = workflow.build().expect("flow control document").json();

    assert_eq!(
        document["nodes"][0]["flowControl"],
        json!({
            "concurrency": {
                "key": "customer",
                "limit": 2,
                "scope": "trigger"
            }
        })
    );
}

#[test]
fn authoring_builder_serializes_terminal_defer_configuration() {
    let mut workflow = Workflow::create("orders");
    let node = workflow.node("core.mapping").handle();
    workflow.entry([node]);
    let declaration = DeferSpec::new(
        "notify",
        DeferTarget::new("notifications", "1.0.0").scope("tenant-a"),
        [DeferRunOn::Success],
        DeferExpression::path("$.execution"),
        DeferExpression::literal(json!("notify")),
        3,
    );
    workflow.max_fan_out(4).defer(declaration.clone());

    let document = workflow.build().expect("defer document").json();

    assert_eq!(document["workflow"]["maxFanOut"], json!(4));
    assert_eq!(document["defers"][0]["id"], json!("notify"));
    assert_eq!(
        document["defers"][0]["target"],
        json!({
            "type": "workflowRun",
            "workflowId": "notifications",
            "version": "1.0.0",
            "scope": "tenant-a"
        })
    );
    assert_eq!(document["defers"][0]["runOn"], json!(["success"]));
    assert_eq!(
        document["defers"][0]["input"],
        json!({"expression": "path", "value": "$.execution"})
    );
    assert_eq!(
        document["defers"][0]["idempotency"],
        json!({"expression": "literal", "value": "notify"})
    );
    assert_eq!(document["defers"][0]["maxDepth"], json!(3));

    let mut invalid = Workflow::create("invalid-defers");
    let node = invalid.node("core.mapping").handle();
    invalid.entry([node]);
    invalid
        .max_fan_out(1)
        .defer(declaration.clone())
        .defer(declaration);

    let report = invalid.validate();

    assert!(!report.valid());
    assert!(report.diagnostics.iter().any(|diagnostic| {
        diagnostic.code == "invalid_document" && diagnostic.path == "defers"
    }));
    assert!(report.diagnostics.iter().any(|diagnostic| {
        diagnostic.code == "invalid_document" && diagnostic.path == "defers[1].id"
    }));
}

#[test]
fn defer_conversion_reports_typed_version_and_scope_errors() {
    let invalid_version = DeferSpec::new(
        "invalid-version",
        DeferTarget::new("notifications", "not-a-version"),
        IterEmpty(),
        DeferExpression::literal(json!(null)),
        DeferExpression::literal(json!("key")),
        1,
    );
    assert!(matches!(
        invalid_version.into_engine(),
        Err(DeferBuildError::InvalidVersion)
    ));

    let mut target = DeferTarget::new("notifications", "1.0.0");
    target.scope = Some(String::new());
    let invalid_scope = DeferSpec::new(
        "invalid-scope",
        target,
        IterEmpty(),
        DeferExpression::literal(json!(null)),
        DeferExpression::literal(json!("key")),
        1,
    );
    assert!(matches!(
        invalid_scope.into_engine(),
        Err(DeferBuildError::InvalidScope)
    ));
}

#[test]
fn parsing_the_corpus_cases_is_stable() {
    // Arrange
    let cases: &[(&[u8], bool)] = &[
            (
                br#"{"apiVersion":"1.0.0","workflow":{"id":"reserva","entry":["validar"]},"nodes":[{"id":"validar","operation":"core.mapping","input":{"b":2,"a":1}}]}"#,
                true,
            ),
            (
                br#"{"apiVersion":"1.0.0","workflow":{"id":"reserva","entry":["cargar"]},"consts":[{"BASE_URL":"https://api.ejemplo.com"}],"nodes":[{"id":"cargar","operation":"core.mapping","input":{"a":1}},{"id":"validar","operation":"core.mapping","input":{"primerId":"@node.cargar.output.rows[0].id","base":"@consts.BASE_URL"}}]}"#,
                true,
            ),
            (
                br#"{"apiVersion":"1.0.0","workflow":{"id":"reserva","entry":["validar"]},"nodes":[{"id":"validar","operation":"core.mapping","input":{},"unexpected":true}]}"#,
                false,
            ),
        ];

    // Act
    let results = cases
        .iter()
        .map(|(bytes, expected)| (Workflow::parse(bytes).is_ok(), *expected))
        .collect::<Vec<_>>();

    // Assert
    for (actual, expected) in results {
        assert_eq!(actual, expected, "case valid={expected}");
    }
}

#[test]
#[cfg(not(feature = "yaml"))]
fn yaml_authoring_requires_its_feature_while_json_remains_available() {
    // Arrange
    let yaml = b"apiVersion: 1.0.0\nworkflow:\n  id: orders\nnodes: []\n";
    let json = br#"{"apiVersion":"1.0.0","workflow":{"id":"orders","entry":["start"]},"nodes":[{"id":"start","operation":"core.mapping","input":{}}]}"#;

    // Act
    let yaml_result = Workflow::parse(yaml);
    let json_result = Workflow::parse(json);

    // Assert
    let report = yaml_result.expect_err("YAML needs the yaml feature");
    assert_eq!(report.diagnostics[0].code, "invalid_document");
    assert_eq!(
        report.diagnostics[0].reference.as_deref(),
        Some("YAML authoring requires the `yaml` feature")
    );
    assert!(json_result.is_ok());
}

#[test]
#[cfg(feature = "yaml")]
fn json_and_yaml_parity_fixtures_share_canonical_identity() {
    // Arrange
    let json = include_str!("../../../../contracts/1.0.0/fixtures/authoring-parity.json");
    let yaml = include_str!("../../../../contracts/1.0.0/fixtures/authoring-parity.yaml");

    // Act
    let from_json = Workflow::parse(json.as_bytes()).expect("json fixture");
    let from_yaml = Workflow::parse(yaml.as_bytes()).expect("yaml fixture");
    let round_trip = Workflow::parse(from_json.yaml().as_bytes()).expect("yaml emit");

    // Assert
    assert_eq!(from_json.digest(), from_yaml.digest());
    assert_eq!(from_json.canonical_bytes(), from_yaml.canonical_bytes());
    assert_eq!(round_trip.digest(), from_json.digest());
}

#[test]
fn graph_json_key_order_and_whitespace_do_not_change_digest() {
    // Arrange
    let compact = r#"{"apiVersion":"1.0.0","workflow":{"id":"ordered","entry":["start"]},"nodes":[{"id":"start","operation":"core.mapping","input":{"value":"@event.value"}}]}"#;
    let reordered = r#"
      {
        "nodes": [{ "input": { "value": "@event.value" }, "operation": "core.mapping", "id": "start" }],
        "workflow": { "entry": ["start"], "id": "ordered" },
        "apiVersion": "1.0.0"
      }
    "#;

    // Act
    let compact_document = Workflow::parse(compact.as_bytes()).expect("compact JSON");
    let reordered_document = Workflow::parse(reordered.as_bytes()).expect("reordered JSON");

    // Assert
    assert_eq!(compact_document.json(), reordered_document.json());
    assert_eq!(
        compact_document.canonical_bytes(),
        reordered_document.canonical_bytes()
    );
    assert_eq!(compact_document.digest(), reordered_document.digest());
}

#[test]
#[cfg(feature = "yaml")]
fn rust_builder_matches_the_cross_sdk_authoring_fixture() {
    // Arrange
    let mut workflow = Workflow::create("builder-parity");
    let start_value = workflow.input().field("value").expect("input value");
    let start = workflow
        .node_named("start", "core.mapping")
        .input([("value", start_value)]);
    let fork = workflow
        .node_named("fork", "core.mapping")
        .input(IterEmpty::<(String, ValueExpr)>());
    let left = workflow
        .node_named("left", "core.mapping")
        .input(IterEmpty::<(String, ValueExpr)>());
    let right = workflow
        .node_named("right", "core.mapping")
        .input(IterEmpty::<(String, ValueExpr)>());
    let join = workflow
        .node_named("join", "core.mapping")
        .input(IterEmpty::<(String, ValueExpr)>());
    let wait = workflow.wait_for("wait", "orders.ready", "@event.orderId", 5_000);
    let call = workflow.workflow_call("call", "child", Some("1.0.0"), None);
    workflow.entry([start.clone()]);
    workflow.edge(start.succeeded(), fork.clone());
    workflow.edge_all(fork.succeeded(), [left.clone(), right.clone()]);
    workflow.edge(all(vec![left.succeeded(), right.succeeded()]), join.clone());
    workflow.edge(join.succeeded(), wait.clone());
    workflow.edge(wait.succeeded(), call);

    let expected: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../contracts/1.0.0/fixtures/authoring-builder-parity.json"
    ))
    .expect("golden fixture");

    // Act
    let actual = workflow.build().expect("builder document").json();
    let parsed_json =
        Workflow::parse(&serde_json::to_vec(&actual).expect("serialize builder JSON for parsing"))
            .expect("parse complex JSON fixture shape");
    let serialized_json = serde_json::to_vec(&parsed_json.json()).expect("serialize parsed JSON");
    let json_round_trip = Workflow::parse(&serialized_json).expect("parse serialized JSON");
    let from_yaml = Workflow::parse(
        include_str!("../../../../contracts/1.0.0/fixtures/authoring-builder-parity.yaml")
            .as_bytes(),
    )
    .expect("equivalent YAML fixture");

    // Assert
    assert_eq!(actual, expected);
    assert_eq!(from_yaml.json(), expected);
    assert_eq!(json_round_trip.json(), expected);
}

#[test]
fn semantic_authoring_change_changes_versioned_digest() {
    // Arrange
    let source = include_str!("../../../../contracts/1.0.0/fixtures/authoring-parity.json");
    let original = Workflow::parse(source.as_bytes()).expect("valid fixture");
    let changed = source.replace("orders.json", "orders-v2.json");

    // Act
    let changed_document = Workflow::parse(changed.as_bytes()).expect("semantic change");

    // Assert
    assert_ne!(changed_document.digest(), original.digest());
}

#[test]
#[cfg(feature = "yaml")]
fn yaml_authoring_rejects_values_outside_the_json_subset() {
    // Arrange
    let invalid_documents = [
        include_str!(
            "../../../../contracts/1.0.0/fixtures/authoring-invalid-yaml/duplicate-key.yaml"
        ),
        include_str!(
            "../../../../contracts/1.0.0/fixtures/authoring-invalid-yaml/non-string-key.yaml"
        ),
        include_str!("../../../../contracts/1.0.0/fixtures/authoring-invalid-yaml/merge-key.yaml"),
        include_str!("../../../../contracts/1.0.0/fixtures/authoring-invalid-yaml/alias.yaml"),
        include_str!("../../../../contracts/1.0.0/fixtures/authoring-invalid-yaml/tag.yaml"),
        include_str!(
            "../../../../contracts/1.0.0/fixtures/authoring-invalid-yaml/non-finite-number.yaml"
        ),
    ];

    // Act
    let reports = invalid_documents
        .iter()
        .map(|source| Workflow::parse(source.as_bytes()).expect_err("invalid YAML"))
        .collect::<Vec<_>>();

    // Assert
    assert_eq!(reports.len(), invalid_documents.len());
    assert!(reports.iter().all(|report| {
        report.structural_only
            && report.diagnostics.len() == 1
            && report
                .diagnostics
                .iter()
                .all(|diagnostic| diagnostic.path == "$" && diagnostic.code == "invalid_document")
    }));
}

#[test]
#[cfg(feature = "yaml")]
fn yaml_authoring_preserves_plain_strings_containing_anchor_markers() {
    // Arrange
    let yaml = br#"apiVersion: "1.0.0"
workflow:
  id: sample
  name: literal & marker * text
  entry: [start]
nodes:
  - id: start
    operation: core.mapping
    input: {}
"#;

    // Act
    let parsed = Workflow::parse(yaml).expect("plain scalar string");

    // Assert
    assert_eq!(parsed.json()["workflow"]["name"], "literal & marker * text");
}

#[test]
#[cfg(feature = "yaml")]
fn yaml_authoring_preserves_anchor_markers_in_block_scalar_strings() {
    // Arrange
    let yaml = br#"apiVersion: "1.0.0"
workflow:
  id: sample
  entry: [start]
nodes:
  - id: start
    operation: core.mapping
    input:
      text: |
        &literal-anchor
        *literal-alias
"#;

    // Act
    let document = Workflow::parse(yaml).expect("literal block strings are data");

    // Assert
    assert_eq!(
        document.json()["nodes"][0]["input"]["text"],
        "&literal-anchor\n*literal-alias\n"
    );
}

#[test]
#[cfg(feature = "yaml")]
fn yaml_authoring_rejects_anchors_after_explicitly_indented_compact_mapping_scalars() {
    // Arrange
    let yaml = br#"apiVersion: "1.0.0"
workflow:
  id: sample
  entry: [start]
nodes:
  - id: |2-
      start
    operation: &op core.mapping
    input: {}
"#;

    // Act
    let report = Workflow::parse(yaml).expect_err("anchors are not supported");

    // Assert
    assert_eq!(report.diagnostics[0].code, "invalid_document");
    assert_eq!(report.diagnostics[0].path, "$");
    assert_eq!(
        report.diagnostics[0].reference.as_deref(),
        Some("YAML aliases and anchors are not supported")
    );
}

#[test]
#[cfg(feature = "yaml")]
fn yaml_authoring_preserves_markers_in_explicitly_indented_sequence_scalars() {
    // Arrange
    let yaml = br#"apiVersion: "1.0.0"
workflow:
  id: sample
  entry: [start]
nodes:
  - id: start
    operation: core.mapping
    input:
      values:
        - |2-
          &literal
          *literal
"#;

    // Act
    let document = Workflow::parse(yaml).expect("literal markers in a sequence scalar");

    // Assert
    assert_eq!(
        document.json()["nodes"][0]["input"]["values"][0],
        "&literal\n*literal"
    );
}

#[test]
fn unknown_field_fixture_is_rejected() {
    // Arrange
    let bytes = include_bytes!("../../../../contracts/1.0.0/fixtures/unknown-field.json");

    // Act
    let report = Workflow::parse(bytes).expect_err("unknown field");

    // Assert
    assert!(
        report
            .diagnostics
            .iter()
            .any(|diagnostic| diagnostic.code == "invalid_document")
    );
}

#[test]
fn construction_is_pure_and_deterministic() {
    // Arrange
    let (first, _) = example();
    let (second, _) = example();

    // Act
    let first_digest = first.build().unwrap().digest();
    let second_digest = second.build().unwrap().digest();

    // Assert
    assert_eq!(first_digest, second_digest);
}

#[test]
fn the_default_sdk_catalog_contains_only_core_operations() {
    // Arrange
    let catalog: serde_json::Value =
        serde_json::from_str(authoring_semantic::OPERATIONS_JSON).expect("catalog JSON");
    let operations = catalog
        .get("operations")
        .and_then(serde_json::Value::as_array)
        .expect("catalog operations");

    // Act
    let names = operations
        .iter()
        .filter_map(|operation| operation.get("name").and_then(serde_json::Value::as_str))
        .collect::<Vec<_>>();

    // Assert
    assert_eq!(names.len(), 7);
    assert!(names.iter().all(|name| name.starts_with("core.")));
    assert!(!names.iter().any(|name| {
        name.contains("http")
            || name.contains("sql")
            || name.contains("python")
            || name.contains("data")
            || name.contains("cache")
            || name.contains("decision")
    }));
}

#[test]
fn observability_builders_reuse_metrics_policy_and_preserve_expression_values() {
    // Arrange
    let mut workflow = Workflow::create("observability");
    let input = workflow.input();
    let node = workflow
        .node_named("run", "core.mapping")
        .span(
            Span::new("run")
                .record_input(false)
                .attribute("tenant", input.clone().field("tenant").expect("reference")),
        )
        .expect("span")
        .handle();
    workflow
        .metrics(serde_json::from_value(json!({
            "metrics": {"items": {"kind": "histogram", "unit": "1", "value": input.field("items").expect("reference").to_json().expect("expression")}}
        })).expect("metrics"))
        .trace_spec(Trace::new().attribute("service", ValueExpr::Literal(json!("orders"))))
        .expect("trace")
        .entry([node]);

    // Act
    let document = workflow.build().expect("valid").json();

    // Assert
    assert_eq!(
        document["workflow"]["metricsPolicy"]["metrics"]["items"]["value"],
        json!("@event.items")
    );
    assert_eq!(
        document["workflow"]["trace"]["attributes"]["service"],
        json!("orders")
    );
    assert_eq!(document["nodes"][0]["trace"]["recordInput"], json!(false));
}

#[test]
fn semantic_compaction_report_is_optional_and_allow_suppresses_codes() {
    let document = br#"{
      "apiVersion":"1.0.0",
      "workflow":{"id":"compaction","entry":["normalize"]},
      "nodes":[
        {"id":"normalize","operation":"core.mapping","input":{"name":"@event.customer.name"}},
        {"id":"store","operation":"core.mapping","input":{"customer":"@node.normalize.output.name"}}
      ],
      "edges":[{"from":"normalize","to":"store"}]
    }"#;

    let report = Workflow::validate_semantic_bytes(document, None);
    assert!(report.valid());
    assert_eq!(
        report
            .compaction
            .as_ref()
            .map(|summary| summary.foldable_nodes),
        Some(1)
    );
    assert_eq!(
        report
            .diagnostics
            .iter()
            .find(|diagnostic| diagnostic.code == "foldable_mapping_node")
            .and_then(|diagnostic| diagnostic.severity),
        Some(DiagnosticSeverity::Warning)
    );

    let options = AuthoringValidationOptions {
        allow: vec!["foldable_mapping_node".into()],
    };
    let suppressed = Workflow::validate_semantic_bytes_with_options(document, None, &options);
    assert!(suppressed.valid());
    assert!(suppressed.compaction.is_none());
    assert!(
        suppressed
            .diagnostics
            .iter()
            .all(|diagnostic| diagnostic.code != "foldable_mapping_node")
    );
}

#[cfg(feature = "testing")]
async fn run_compaction_fixture(session: &TestSession, document: Value, input: Value) -> Value {
    let workflow = Workflow::from_json(&document.to_string()).expect("workflow parses");
    let registration = session
        .register(workflow)
        .await
        .expect("workflow registers");
    let input = input
        .as_object()
        .expect("fixture input is an object")
        .clone();
    let execution = session
        .start(&registration, input)
        .await
        .expect("execution starts");
    session.run_until_idle().await.expect("execution completes");
    let result = execution.result().await.expect("terminal result");
    assert_eq!(result.status.as_str(), "succeeded");
    result.output.expect("terminal payload")
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn folding_mappings_chains_and_conditions_preserves_terminal_output() {
    let session = TestSession::builder().build().await.expect("test session");
    let fixtures = [
        (
            json!({
                "apiVersion": "1.0.0",
                "workflow": {"id": "mapping-before", "entry": ["normalize"]},
                "nodes": [
                    {"id": "normalize", "operation": "core.mapping", "input": {"name": "@event.customer.name"}},
                    {"id": "store", "operation": "core.mapping", "input": {"customer": "@node.normalize.output.name"}},
                    {"id": "finish", "operation": "core.end", "input": {"kind": "data", "payload": {"value": "@node.store.output.customer"}}}
                ],
                "edges": [{"from": "normalize", "to": "store"}, {"from": "store", "to": "finish"}]
            }),
            json!({
                "apiVersion": "1.0.0",
                "workflow": {"id": "mapping-after", "entry": ["store"]},
                "nodes": [
                    {"id": "store", "operation": "core.mapping", "input": {"customer": "@event.customer.name"}},
                    {"id": "finish", "operation": "core.end", "input": {"kind": "data", "payload": {"value": "@node.store.output.customer"}}}
                ],
                "edges": [{"from": "store", "to": "finish"}]
            }),
            json!({"customer": {"name": "Ada"}}),
            json!({"kind": "data", "payload": {"value": "Ada"}}),
        ),
        (
            json!({
                "apiVersion": "1.0.0",
                "workflow": {"id": "chain-before", "entry": ["first"]},
                "nodes": [
                    {"id": "first", "operation": "core.mapping", "input": {"name": "@event.customer.name"}},
                    {"id": "second", "operation": "core.mapping", "input": {"copy": "@node.first.output.name"}},
                    {"id": "store", "operation": "core.mapping", "input": {"customer": "@node.second.output.copy"}},
                    {"id": "finish", "operation": "core.end", "input": {"kind": "data", "payload": {"value": "@node.store.output.customer"}}}
                ],
                "edges": [{"from": "first", "to": "second"}, {"from": "second", "to": "store"}, {"from": "store", "to": "finish"}]
            }),
            json!({
                "apiVersion": "1.0.0",
                "workflow": {"id": "chain-after", "entry": ["store"]},
                "nodes": [
                    {"id": "store", "operation": "core.mapping", "input": {"customer": "@event.customer.name"}},
                    {"id": "finish", "operation": "core.end", "input": {"kind": "data", "payload": {"value": "@node.store.output.customer"}}}
                ],
                "edges": [{"from": "store", "to": "finish"}]
            }),
            json!({"customer": {"name": "Ada"}}),
            json!({"kind": "data", "payload": {"value": "Ada"}}),
        ),
        (
            json!({
                "apiVersion": "1.0.0",
                "workflow": {"id": "condition-before", "entry": ["start"]},
                "nodes": [
                    {"id": "start", "operation": "core.mapping", "input": {}},
                    {"id": "condition", "operation": "core.mapping", "input": {"allowed": "@event.allowed"}},
                    {"id": "accept", "operation": "core.end", "input": {"kind": "data", "payload": {"result": "accepted"}}},
                    {"id": "reject", "operation": "core.end", "input": {"kind": "data", "payload": {"result": "rejected"}}}
                ],
                "edges": [
                    {"from": "start", "to": "condition"},
                    {"from": "condition", "to": "accept", "when": {"$eq": ["@node.condition.output.allowed", true]}},
                    {"from": "condition", "to": "reject", "when": {"$eq": ["@node.condition.output.allowed", false]}}
                ]
            }),
            json!({
                "apiVersion": "1.0.0",
                "workflow": {"id": "condition-after", "entry": ["start"]},
                "nodes": [
                    {"id": "start", "operation": "core.mapping", "input": {}},
                    {"id": "accept", "operation": "core.end", "input": {"kind": "data", "payload": {"result": "accepted"}}},
                    {"id": "reject", "operation": "core.end", "input": {"kind": "data", "payload": {"result": "rejected"}}}
                ],
                "edges": [
                    {"from": "start", "to": "accept", "when": {"$eq": ["@event.allowed", true]}},
                    {"from": "start", "to": "reject", "when": {"$eq": ["@event.allowed", false]}}
                ]
            }),
            json!({"allowed": true}),
            json!({"kind": "data", "payload": {"result": "accepted"}}),
        ),
        (
            json!({
                "apiVersion": "1.0.0",
                "workflow": {"id": "condition-before-false", "entry": ["start"]},
                "nodes": [
                    {"id": "start", "operation": "core.mapping", "input": {}},
                    {"id": "condition", "operation": "core.mapping", "input": {"allowed": "@event.allowed"}},
                    {"id": "accept", "operation": "core.end", "input": {"kind": "data", "payload": {"result": "accepted"}}},
                    {"id": "reject", "operation": "core.end", "input": {"kind": "data", "payload": {"result": "rejected"}}}
                ],
                "edges": [
                    {"from": "start", "to": "condition"},
                    {"from": "condition", "to": "accept", "when": {"$eq": ["@node.condition.output.allowed", true]}},
                    {"from": "condition", "to": "reject", "when": {"$eq": ["@node.condition.output.allowed", false]}}
                ]
            }),
            json!({
                "apiVersion": "1.0.0",
                "workflow": {"id": "condition-after-false", "entry": ["start"]},
                "nodes": [
                    {"id": "start", "operation": "core.mapping", "input": {}},
                    {"id": "accept", "operation": "core.end", "input": {"kind": "data", "payload": {"result": "accepted"}}},
                    {"id": "reject", "operation": "core.end", "input": {"kind": "data", "payload": {"result": "rejected"}}}
                ],
                "edges": [
                    {"from": "start", "to": "accept", "when": {"$eq": ["@event.allowed", true]}},
                    {"from": "start", "to": "reject", "when": {"$eq": ["@event.allowed", false]}}
                ]
            }),
            json!({"allowed": false}),
            json!({"kind": "data", "payload": {"result": "rejected"}}),
        ),
    ];

    for (before, after, input, expected) in fixtures {
        let before_output = run_compaction_fixture(&session, before, input.clone()).await;
        let after_output = run_compaction_fixture(&session, after, input).await;
        assert_eq!(before_output, expected);
        assert_eq!(after_output, expected);
    }
    session.close();
}
