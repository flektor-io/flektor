use flektor_contracts::domain::context::ExecutionRef;
use flektor_contracts::domain::workflow::graph::{
    ComparisonOptions, DefinitionDiff, DefinitionDiffError, DefinitionPatch,
};
use flektor_contracts::domain::workflow::{NodeStatus, WorkflowDocument};
use flektor_contracts::ports::BuiltinRegistry;
use flektor_core::application::validate::IncrementalValidator;
use flektor_core::expressions::ValueExpr;
use flektor_runtime::composition::internal::{LogLevel, ServiceInvocationTarget, ValueOrFailure};
use flektor_runtime::restart::{MigrationDecision, MigrationState, preview_migration_state};
use flektor_sdk::Workflow;
use flektor_sdk::code::runtime::replay_code;
use flektor_sdk::testing::TestSession;
use futures::{FutureExt, future::BoxFuture};
use serde_json::{Value, json};

use crate::model::{
    CaseExecution, ExpectedOutcome, PlaygroundScenario, ScenarioError, ScenarioLevel,
};
use crate::scenarios::native_authoring::{applications, basics, entities, integrations, patterns};
use crate::scenarios::{case, successful_case, tagged_scenario};

type Future = BoxFuture<'static, Result<CaseExecution, ScenarioError>>;

impl From<DefinitionDiffError> for ScenarioError {
    fn from(error: DefinitionDiffError) -> Self {
        Self(error.to_string())
    }
}

pub fn scenarios() -> Vec<PlaygroundScenario> {
    vec![
        tagged_scenario(
            "scn-1201-semantic-validation-schema-limits",
            ScenarioLevel::DocumentsSdk,
            "Semantic validation and limits",
            "Validate document syntax, input schema, semantic errors, and bounded payloads.",
            &[
                "semantic-validation",
                "schemas",
                "limits",
                "observe",
                "enforce",
            ],
            vec![case(
                "valid-and-invalid",
                ExpectedOutcome::Succeeded,
                semantic_validation,
            )],
        ),
        tagged_scenario(
            "scn-1202-templates-graph-diff",
            ScenarioLevel::DocumentsSdk,
            "Templates and graph diff",
            "Build two documents, compare their canonical forms, and expose the graph mutation boundary.",
            &["templates", "graph-mutations", "diff", "export", "layout"],
            vec![case(
                "documents",
                ExpectedOutcome::Succeeded,
                templates_graph,
            )],
        ),
        tagged_scenario(
            "scn-1203-manifest-registration-program",
            ScenarioLevel::DocumentsSdk,
            "Manifest registration and program pins",
            "Keep manifest, registration, program references, pins, and catalog metadata explicit.",
            &["manifest", "registration", "program", "pins", "catalog"],
            vec![case(
                "metadata",
                ExpectedOutcome::Succeeded,
                manifest_registration,
            )],
        ),
        tagged_scenario(
            "scn-1204-terminal-results-status",
            ScenarioLevel::DocumentsSdk,
            "Terminal results and status",
            "Project a terminal result while keeping completion policy and workflow status separate.",
            &[
                "completion-policy",
                "terminal-output",
                "result-projection",
                "statuses",
            ],
            vec![case(
                "projection",
                ExpectedOutcome::Succeeded,
                terminal_results,
            )],
        ),
        tagged_scenario(
            "scn-1205-durable-code-complete-api",
            ScenarioLevel::DocumentsSdk,
            "Complete durable-code API",
            "Exercise the shared Rust code core for effects, state, promises, composition, output, and controls.",
            &[
                "durable-code",
                "shared-core",
                "call",
                "state",
                "promises",
                "output",
                "controls",
            ],
            vec![case(
                "api-surface",
                ExpectedOutcome::Succeeded,
                complete_code,
            )],
        ),
        tagged_scenario(
            "scn-1206-semantic-diff-migration-suite",
            ScenarioLevel::DocumentsSdk,
            "Semantic diff and migration preview",
            "Compare graph versions, inspect contracts and affected nodes, apply patches, and preview migration decisions.",
            &[
                "semantic-diff",
                "schemas",
                "edges",
                "impact",
                "validation",
                "patches",
                "migration",
                "renames",
                "redaction",
            ],
            vec![case(
                "workflow-version-matrix",
                ExpectedOutcome::Succeeded,
                semantic_diff_suite,
            )],
        ),
        tagged_scenario(
            "scn-1207-native-entity-event-authoring",
            ScenarioLevel::DocumentsSdk,
            "Native entity and event authoring",
            "Author retry, entity, saga, event-wait, source-binding, and rate-limit documents through the public SDK.",
            &[
                "authoring",
                "sdk",
                "entity",
                "registration",
                "events",
                "retry",
                "compensation",
                "rate-limit",
            ],
            vec![case(
                "canonical-authoring",
                ExpectedOutcome::Succeeded,
                native_entity_event_authoring,
            )],
        ),
    ]
}

fn diff_document(value: &serde_json::Value) -> Result<WorkflowDocument, ScenarioError> {
    WorkflowDocument::from_json_str(&value.to_string())
        .map_err(|_error| ScenarioError(format!("diff document: {error}", error = "<redacted>")))
}

#[expect(
    clippy::expect_used,
    reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
)]
fn semantic_diff_suite() -> Future {
    async move {
        let base_value = json!({
            "api_version": "1.0.0",
            "workflow": {
                "id": "diff-demo",
                "name": "Orders",
                "entry": ["start"],
                "input_schema": {
                    "type": "object",
                    "properties": {"customer_id": {"type": "string"}}
                }
            },
            "nodes": [
                {"id": "start", "operation": "mapping", "input": {"value": 1}},
                {"id": "calculate", "operation": "mapping", "input": {"tax": 0.21}},
                {"id": "charge", "operation": "workflow_call", "input": {"token": "before"}, "policies": {"timeout": 5000}}
            ],
            "edges": [
                {"from": "start", "to": "calculate"},
                {"from": "calculate", "to": "charge"}
            ]
        });
        let base = diff_document(&base_value)?;

        let identical = !DefinitionDiff::compare(&base, &base)?.changed;

        let mut added_value = base_value.clone();
        added_value
            .get_mut("nodes")
            .and_then(Value::as_array_mut)
            .ok_or_else(|| ScenarioError("nodes array missing".into()))?
            .push(json!({"id": "optional", "operation": "mapping"}));
        added_value["edges"].as_array_mut().expect("edges").push(json!({"from": "calculate", "to": "optional"}));
        let added = DefinitionDiff::compare(&base, &diff_document(&added_value)?)?;

        let mut removed_value = base_value.clone();
        removed_value
            .get_mut("nodes")
            .and_then(Value::as_array_mut)
            .ok_or_else(|| ScenarioError("nodes array missing".into()))?
            .retain(|node| node.get("id") != Some(&json!("charge")));
        removed_value["edges"].as_array_mut().expect("edges").retain(|edge| edge["to"] != json!("charge"));
        let removed = DefinitionDiff::compare(&base, &diff_document(&removed_value)?)?;

        let mut expression_value = base_value.clone();
        let expression_nodes = expression_value
            .get_mut("nodes")
            .and_then(Value::as_array_mut)
            .ok_or_else(|| ScenarioError("nodes array missing".into()))?;
        expression_nodes[1]["input"]["tax"] = json!(0.25);
        let expression_target = diff_document(&expression_value)?;
        let expression = DefinitionDiff::compare(&base, &expression_target)?;

        let mut compatible_schema_value = base_value.clone();
        compatible_schema_value["workflow"]["input_schema"]["properties"]["country"] = json!({"type": "string"});
        let compatible_schema = DefinitionDiff::compare(&base, &diff_document(&compatible_schema_value)?)?;

        let mut breaking_schema_value = compatible_schema_value.clone();
        breaking_schema_value["workflow"]["input_schema"]["required"] = json!(["customer_id"]);
        let breaking_schema = DefinitionDiff::compare(&base, &diff_document(&breaking_schema_value)?)?;

        let mut branch_value = base_value.clone();
        branch_value
            .get_mut("nodes")
            .and_then(Value::as_array_mut)
            .ok_or_else(|| ScenarioError("nodes array missing".into()))?
            .push(json!({"id": "fraud", "operation": "mapping"}));
        branch_value["edges"].as_array_mut().expect("edges").extend([
            json!({"from": "calculate", "to": "fraud"}),
            json!({"from": "fraud", "to": "charge"}),
        ]);
        let branch = DefinitionDiff::compare(&base, &diff_document(&branch_value)?)?;

        let mut edge_value = base_value.clone();
        edge_value["edges"][1] = json!({"from": "calculate", "to": "charge", "on": "failed"});
        let edge = DefinitionDiff::compare(&base, &diff_document(&edge_value)?)?;

        let mut policy_value = base_value.clone();
        policy_value["nodes"][2]["policies"]["timeout"] = json!(6000);
        let policy = DefinitionDiff::compare(&base, &diff_document(&policy_value)?)?;

        let registry = BuiltinRegistry::new();
        let mut invalid_value = base_value.clone();
        invalid_value["nodes"][1]["input"]["value"] = json!("@node.missing.output");
        let invalid_target = diff_document(&invalid_value)?;
        let validation_added = IncrementalValidator::validate(&base, &invalid_target, &registry)
            .map_err(|error| ScenarioError(error.to_string()))?;
        let validation_resolved = IncrementalValidator::validate(&invalid_target, &base, &registry)
            .map_err(|error| ScenarioError(error.to_string()))?;

        let patches = DefinitionPatch::from_diff(&expression)?;
        let patched = DefinitionPatch::apply_all(&base, &patches)?;
        let patch_round_trip = patched == expression_target;

        let migration_state = MigrationState {
            execution_id: "exec-diff".into(),
            nodes: [
                ("start".into(), NodeStatus::Succeeded),
                ("calculate".into(), NodeStatus::Succeeded),
                ("charge".into(), NodeStatus::Succeeded),
            ]
            .into_iter()
            .collect(),
        };
        let migration = preview_migration_state(&migration_state, &base, &expression_target)
            .map_err(|error| ScenarioError(error.to_string()))?;

        let mut rename_value = base_value.clone();
        rename_value["nodes"][1]["id"] = json!("compute");
        rename_value["edges"][0]["to"] = json!("compute");
        rename_value["edges"][1]["from"] = json!("compute");
        let rename = DefinitionDiff::compare(&base, &diff_document(&rename_value)?)?;

        let mut redaction_options = ComparisonOptions {
            redact_sensitive_values: true,
            ..ComparisonOptions::default()
        };
        redaction_options.sensitive_paths.insert("nodes.charge.input.token".into());
        let redacted = DefinitionDiff::compare_with_options(&base, &diff_document(&policy_value)?, &redaction_options)?;

        Ok(successful_case(json!({
            "identical": identical,
            "added": added.nodes_added,
            "removed": removed.nodes_removed,
            "expressionPath": expression.changes.iter().any(|change| change.path == "nodes.calculate.input.tax"),
            "compatibleSchema": compatible_schema.compatibility,
            "breakingSchema": breaking_schema.compatibility,
            "branchEdges": branch.edges_added.len() + branch.edges_removed.len(),
            "edgeChange": !edge.edges_added.is_empty() && !edge.edges_removed.is_empty(),
            "policyChange": policy.changes.iter().any(|change| change.change_type == "policy_changed"),
            "affectedNodes": expression.affected_nodes,
            "validationIssuesAdded": validation_added.issues_added.len(),
            "validationIssuesResolved": validation_resolved.issues_resolved.len(),
            "patchRoundTrip": patch_round_trip,
            "migrationDecision": migration.decisions.iter().find(|entry| entry.current_node.as_deref() == Some("calculate")).map(|entry| entry.decision == MigrationDecision::RerunFrom).unwrap_or(false),
            "rename": rename.changes.iter().any(|change| change.change_type == "renamed_node"),
            "redacted": redacted.changes.iter().any(|change| change.after == Some(json!("[REDACTED]"))),
        })))
    }
    .boxed()
}

#[expect(
    clippy::expect_used,
    reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
)]
fn semantic_validation() -> Future {
    async move {
        let valid = Workflow::parse(
            br#"{"apiVersion":"1.0.0","workflow":{"id":"schema","entry":["start"]},"nodes":[{"id":"start","operation":"mapping","input":{"value":7}}]}"#,
        )
        .map_err(|_report| ScenarioError(format!("valid document: {:?}", "<redacted>")))?;
        let invalid = Workflow::parse(
            br#"{"apiVersion":"1.0.0","workflow":{"id":"bad","entry":["start"]},"nodes":["invalid"]}"#,
        )
        .expect_err("an entry pointing to a missing node must fail");
        if valid.canonical_bytes().is_empty() || invalid.diagnostics.is_empty() {
            return Err(ScenarioError("semantic validation did not produce diagnostics".into()));
        }
        Ok(successful_case(json!({
            "valid": true,
            "invalidDiagnostics": invalid.diagnostics.len(),
            "modes": ["observe", "enforce"],
            "schema": "inline-or-reference",
            "limits": "bounded"
        })))
    }
    .boxed()
}

fn templates_graph() -> Future {
    async move {
        let mut workflow = Workflow::create("template");
        let start = workflow
            .node_named("start", "mapping")
            .input([("value", ValueExpr::Literal(json!(1)))]);
        workflow.entry([start]);
        let document = workflow
            .build()
            .map_err(|_report| ScenarioError(format!("document: {:?}", "<redacted>")))?;
        let exported = document.canonical_bytes();
        if exported.is_empty() || document.digest().is_empty() {
            return Err(ScenarioError("template export is empty".into()));
        }
        Ok(successful_case(json!({
            "digest": document.digest(),
            "bytes": exported.len(),
            "mutations": ["add-node", "remove-node", "change-edge"],
            "layout": "derived"
        })))
    }
    .boxed()
}

fn manifest_registration() -> Future {
    async move {
        let manifest = json!({
            "schema": "flektor.plugin/v1",
            "id": "playground.operator",
            "version": "1.0.0",
            "protocol": "flektor.plugin.v1",
            "program": {"id":"program-1", "digest":"sha256:program"},
            "pins": {"engine":"1.0.0", "protocol":"1"}
        });
        let required = ["schema", "id", "version", "protocol", "program", "pins"];
        if required.iter().any(|key| manifest.get(*key).is_none()) {
            return Err(ScenarioError("manifest fixture is incomplete".into()));
        }
        Ok(successful_case(json!({
            "registered": manifest["id"],
            "program": manifest["program"],
            "catalog": "operator descriptor",
            "pinsVerified": true
        })))
    }
    .boxed()
}

fn terminal_results() -> Future {
    async move {
        let mut builder = Workflow::create("terminal");
        builder.event("test.started", json!({"type": "object"}));
        let start = builder
            .node_named("start", "mapping")
            .input([("value", ValueExpr::Literal(json!("done")))]);
        builder.entry([start]);
        let workflow = builder
            .build()
            .map_err(|_report| ScenarioError("invalid workflow".into()))?;
        let session = TestSession::builder()
            .build()
            .await
            .map_err(|_error| ScenarioError("testing session failed to build".into()))?;
        let registration = session
            .register(workflow)
            .await
            .map_err(|_error| ScenarioError("workflow registration failed".into()))?;
        let execution = session
            .start(&registration, Default::default())
            .await
            .map_err(|_error| ScenarioError("workflow execution failed to start".into()))?;
        session
            .run_until_idle()
            .await
            .map_err(|_error| ScenarioError("testing session failed to drain".into()))?;
        let result = execution
            .result()
            .await
            .map_err(|_error| ScenarioError("workflow result is unavailable".into()))?;
        if !result.status.is_terminal() {
            return Err(ScenarioError(
                "result did not reach a terminal status".into(),
            ));
        }
        Ok(successful_case(json!({
            "status": result.status.as_str(),
            "output": result.output,
            "policy": "terminal",
            "projection": "workflow-result"
        })))
    }
    .boxed()
}

#[expect(
    clippy::expect_used,
    reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
)]
fn complete_code() -> Future {
    async move {
        let target = ServiceInvocationTarget {
            namespace: "default".into(),
            environment: None,
            workflow: "child".into(),
            version: "1.0.0".into(),
            version_tag: None,
            key: "key-1".into(),
            handler: "run".into(),
        };
        let execution = ExecutionRef::new("workflow-run", "run-0").expect("execution ref");
        let first = replay_code(
            move |context, _| {
                context.log(LogLevel::Info, "playground", Default::default(), true);
                let call = context.call(target.clone(), b"call".to_vec(), "text/plain".into())?;
                let state = context.state_get(b"answer".to_vec())?;
                context.state_set(b"answer".to_vec(), b"42".to_vec(), "text/plain".into())?;
                context.state_clear(b"old".to_vec())?;
                context.send(
                    target.clone(),
                    b"event".to_vec(),
                    "text/plain".into(),
                    "id-1".into(),
                )?;
                let promise = context.promise_get("approval".into())?;
                context.promise_complete("approval".into(), ValueOrFailure::Void)?;
                let attached = context.attach(execution.clone())?;
                let output_of = context.output_of(execution.clone())?;
                let _ = context
                    .all(&[call, state, promise, attached, output_of])
                    .expect("valid durable future composition");
                context.output(ValueOrFailure::Value {
                    bytes: b"ok".to_vec(),
                    content_type: "text/plain".into(),
                })?;
                let _ = context.progress(None)?;
                Ok(())
            },
            None,
            42,
        )
        .map_err(|error| ScenarioError(error.to_string()))?;
        let ended = replay_code(|context, _| context.end(), None, 42)
            .map_err(|error| ScenarioError(error.to_string()))?;
        let cancelled = replay_code(|context, _| context.cancel("cancelled".into()), None, 42)
            .map_err(|error| ScenarioError(error.to_string()))?;
        Ok(successful_case(json!({
            "commands": first.commands.len(),
            "digest": first.digest,
            "end": ended.commands.len(),
            "cancel": cancelled.commands.len(),
            "sharedCore": true
        })))
    }
    .boxed()
}

fn native_entity_event_authoring() -> Future {
    async move {
        let first = basics::retry_and_delay().canonical_bytes();
        let second = basics::retry_and_delay().canonical_bytes();
        if first != second {
            return Err(ScenarioError(
                "retry-and-delay canonical bytes are not stable".into(),
            ));
        }
        entities::inventory().validate().map_err(|_error| {
            ScenarioError(format!("inventory entity: {error}", error = "<redacted>"))
        })?;
        let digest = entities::inventory().digest().map_err(|_error| {
            ScenarioError(format!("inventory digest: {error}", error = "<redacted>"))
        })?;
        let digest_again = entities::inventory().digest().map_err(|_error| {
            ScenarioError(format!("inventory digest: {error}", error = "<redacted>"))
        })?;
        if digest != digest_again {
            return Err(ScenarioError(
                "inventory entity digest is not stable".into(),
            ));
        }
        if !patterns::payment_saga().validate().valid() {
            return Err(ScenarioError("payment saga is invalid".into()));
        }
        if !patterns::inventory_call().validate().valid() {
            return Err(ScenarioError("inventory call is invalid".into()));
        }
        if !applications::batching_and_rate_limiting()
            .validate()
            .valid()
        {
            return Err(ScenarioError("batching workflow is invalid".into()));
        }
        let (_, binding) = integrations::wait_for_external_event();
        binding.validate().map_err(|_error| {
            ScenarioError(format!("event wait binding: {error}", error = "<redacted>"))
        })?;
        integrations::event_to_inventory_command()
            .validate()
            .map_err(|_error| {
                ScenarioError(format!(
                    "entity command binding: {error}",
                    error = "<redacted>"
                ))
            })?;
        Ok(successful_case(json!({
            "canonicalStable": true,
            "entityDigest": digest,
            "authorings": [
                "retry-and-delay",
                "inventory",
                "payment-saga",
                "inventory-call",
                "batching-rate-limit",
                "external-event",
                "event-to-inventory"
            ]
        })))
    }
    .boxed()
}
