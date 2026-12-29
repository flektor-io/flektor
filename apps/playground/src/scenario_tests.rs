use crate::harness::reporter;
use std::collections::BTreeSet;
use std::future::Future;
use std::thread::Builder as ThreadBuilder;
use tokio::runtime::Builder as RuntimeBuilder;

use crate::scenarios::{catalog, feature_catalog, run_all, run_named, validate_catalog};
use serde_json::Value;

#[test]
fn catalog_integrity_is_pinned_to_eighty_three_scenarios() {
    // Arrange
    let scenarios = catalog();

    // Act
    validate_catalog(&scenarios).expect("catalog integrity");

    // Assert
    assert_eq!(scenarios.len(), 83);
}

#[test]
fn feature_catalog_has_external_evidence_for_non_playground_features() {
    let features = feature_catalog();
    assert!(features.iter().any(|feature| {
        feature.id == "typescript-sdk"
            && feature.kind.to_string() == "external"
            && !feature.evidence.is_empty()
    }));
    assert!(features.iter().all(|feature| !feature.title.is_empty()));
}

macro_rules! scenario_test {
    ($name:ident, $id:literal) => {
        #[tokio::test]
        async fn $name() {
            // Arrange
            let scenario_id = $id;

            // Act
            let result = run_named(scenario_id)
                .await
                .unwrap_or_else(|error| panic!("{scenario_id}: {error}"));

            // Assert
            assert!(result.passed, "{scenario_id}: {result:?}");
        }
    };
}

macro_rules! large_stack_scenario_test {
    ($name:ident, $id:literal) => {
        #[test]
        fn $name() {
            let result = run_with_large_stack(|| run_named($id))
                .unwrap_or_else(|error| panic!("{}: {error}", $id));
            assert!(result.passed, "{}: {:?}", $id, result);
        }
    };
}

fn run_with_large_stack<F, Fut, T>(factory: F) -> T
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = T>,
    T: Send + 'static,
{
    ThreadBuilder::new()
        .name("flektor-playground-test".into())
        .stack_size(8 * 1024 * 1024)
        .spawn(move || {
            let runtime = RuntimeBuilder::new_current_thread()
                .enable_all()
                .build()
                .expect("create test runtime");
            runtime.block_on(factory())
        })
        .expect("spawn large-stack test thread")
        .join()
        .expect("large-stack test thread")
}

scenario_test!(test_scn_0101, "scn-0101-hello-workflow");
scenario_test!(test_scn_0102, "scn-0102-parse-json-yaml");
scenario_test!(test_scn_0103, "scn-0103-canonical-digest");
scenario_test!(test_scn_0104, "scn-0104-dag-dependencies");
scenario_test!(test_scn_0201, "scn-0201-math-numeric");
scenario_test!(test_scn_0202, "scn-0202-collections-filtering");
scenario_test!(test_scn_0203, "scn-0203-string-manipulation");
scenario_test!(test_scn_0204, "scn-0204-logic-conditions");
scenario_test!(test_scn_0205, "scn-0205-expression-edge-cases");
scenario_test!(test_scn_0301, "scn-0301-all-references");
scenario_test!(test_scn_0302, "scn-0302-state-crud");
scenario_test!(test_scn_0303, "scn-0303-delay-fake-clock");
scenario_test!(test_scn_0304, "scn-0304-wait-event-resumption");
scenario_test!(test_scn_0305, "scn-0305-workflow-call-sync-async");
scenario_test!(test_scn_0401, "scn-0401-code-imperative-run");
scenario_test!(test_scn_0402, "scn-0402-combinator-all-any");
scenario_test!(test_scn_0403, "scn-0403-combinator-race-quorum");
scenario_test!(test_scn_0404, "scn-0404-code-timeout");
scenario_test!(test_scn_0405, "scn-0405-durable-replay");
scenario_test!(test_scn_0406, "scn-0406-graph-code-local-host");
scenario_test!(test_scn_0501, "scn-0501-exponential-retries");
scenario_test!(test_scn_0502, "scn-0502-circuit-breaker");
scenario_test!(test_scn_0503, "scn-0503-node-caching");
scenario_test!(test_scn_0504, "scn-0504-sagas-compensation");
scenario_test!(test_scn_0505, "scn-0505-decision-budget-limit");
scenario_test!(test_scn_0601, "scn-0601-custom-operator-manifest");
scenario_test!(test_scn_0602, "scn-0602-inprocess-operator");
scenario_test!(test_scn_0603, "scn-0603-manifest-validation-errors");
scenario_test!(test_scn_0604, "scn-0604-plugin-cancellation");
scenario_test!(test_scn_0701, "scn-0701-http-connector");
scenario_test!(test_scn_0702, "scn-0702-sql-connector");
scenario_test!(test_scn_0703, "scn-0703-cache-connector");
scenario_test!(test_scn_0704, "scn-0704-data-validation-connector");
scenario_test!(test_scn_0705, "scn-0705-decision-table-connector");
scenario_test!(test_scn_0706, "scn-0706-dataframe-connector");
scenario_test!(test_scn_0707, "scn-0707-python-wasm-connector");
scenario_test!(test_scn_0801, "scn-0801-host-readiness-pass");
scenario_test!(test_scn_0802, "scn-0802-host-diagnose-missing-ports");
scenario_test!(test_scn_0803, "scn-0803-observability-sinks");
scenario_test!(test_scn_0804, "scn-0804-data-redaction");
scenario_test!(test_scn_0901, "scn-0901-engine-negotiate");
scenario_test!(test_scn_0902, "scn-0902-stream-flow-control");
scenario_test!(test_scn_0903, "scn-0903-envelope-codec");
scenario_test!(test_scn_0904, "scn-0904-typed-error-envelope");
scenario_test!(test_scn_1001, "scn-1001-control-builtins");
scenario_test!(test_scn_1002, "scn-1002-event-signal-promise");
scenario_test!(test_scn_1003, "scn-1003-lock-human-task");
scenario_test!(test_scn_1004, "scn-1004-foreach-try-compensation");
scenario_test!(test_scn_1005, "scn-1005-continue-cancel-rerun");
scenario_test!(test_scn_1006, "scn-1006-lifecycle-hooks-child-workflow");
scenario_test!(test_scn_1007, "scn-1007-durable-event-ingress");
scenario_test!(test_scn_1008, "scn-1008-deferred-child-workflow");
scenario_test!(test_scn_1101, "scn-1101-engine-kernel-transitions");
scenario_test!(test_scn_1102, "scn-1102-retry-deadline-cancellation");
scenario_test!(
    test_scn_1103,
    "scn-1103-queue-delivery-checkpoint-heartbeat-outbox"
);
scenario_test!(test_scn_1104, "scn-1104-schedules-cron-calendar");
scenario_test!(test_scn_1105, "scn-1105-restart-preview-reuse");
scenario_test!(test_scn_1106, "scn-1106-simulation-batch-entity");
scenario_test!(test_scn_1107, "scn-1107-entity-command-idempotency");
scenario_test!(test_scn_1201, "scn-1201-semantic-validation-schema-limits");
scenario_test!(test_scn_1202, "scn-1202-templates-graph-diff");
scenario_test!(test_scn_1203, "scn-1203-manifest-registration-program");
scenario_test!(test_scn_1204, "scn-1204-terminal-results-status");
scenario_test!(test_scn_1205, "scn-1205-durable-code-complete-api");
scenario_test!(test_scn_1206, "scn-1206-semantic-diff-migration-suite");
scenario_test!(test_scn_1207, "scn-1207-native-entity-event-authoring");
scenario_test!(test_scn_1301, "scn-1301-runtime-policy-enforcement");
scenario_test!(test_scn_1302, "scn-1302-admission-environment-rules");
scenario_test!(test_scn_1303, "scn-1303-static-bulkhead-queue-policy");
scenario_test!(test_scn_1304, "scn-1304-experiments-versioning");
scenario_test!(test_scn_1305, "scn-1305-profiles-secrets-auth-placement");
scenario_test!(test_scn_1401, "scn-1401-host-durable-lifecycle");
scenario_test!(test_scn_1402, "scn-1402-host-persistence-admission");
scenario_test!(test_scn_1403, "scn-1403-execution-control-rpc-auth");
scenario_test!(test_scn_1404, "scn-1404-worker-activation-placement");
scenario_test!(test_scn_1405, "scn-1405-stream-framing-limits");
scenario_test!(test_scn_1501, "scn-1501-plugin-package-lifecycle");
scenario_test!(test_scn_1502, "scn-1502-connector-variants-failures");
scenario_test!(test_scn_1601, "scn-1601-cdc-lease-checkpoint-recovery");
scenario_test!(test_scn_1602, "scn-1602-etl-batch-quality-ledger");
scenario_test!(test_scn_1603, "scn-1603-declarative-data-plane-contract");
large_stack_scenario_test!(test_scn_1701, "scn-1701-feature-showcase");
scenario_test!(test_scn_1801, "scn-1801-host-free-kernel");

#[test]
fn every_case_has_a_complete_tutorial_trace() {
    let results = run_with_large_stack(run_all).expect("all scenarios");
    let mut anchors = BTreeSet::new();
    for result in &results {
        for case in &result.cases {
            assert_eq!(case.tutorial.language, "rust");
            assert!(!case.tutorial.goal.trim().is_empty());
            assert!(!case.tutorial.source.trim().is_empty());
            assert!(!case.tutorial.source_anchor.trim().is_empty());
            assert!(!case.tutorial.dependencies.is_empty());
            assert!(case.tutorial.expected_steps.len() >= 3);
            assert!(anchors.insert(case.tutorial.source_anchor.clone()));
            let expected = case
                .tutorial
                .expected_steps
                .iter()
                .map(|step| step.id.as_str())
                .collect::<BTreeSet<_>>();
            assert!(case.actual.steps.len() >= 3, "{}::{}", result.id, case.id);
            assert!(
                case.actual
                    .steps
                    .iter()
                    .all(|step| expected.contains(step.id.as_str()))
            );
            assert!(case.tutorial.expected_steps.iter().all(|step| {
                case.actual
                    .steps
                    .iter()
                    .any(|observed| observed.id == step.id)
            }));
            assert!(
                case.actual
                    .steps
                    .iter()
                    .all(|step| { !step.id.trim().is_empty() && !step.title.trim().is_empty() })
            );
        }
    }
    let case_count = results
        .iter()
        .map(|result| result.cases.len())
        .sum::<usize>();
    assert_eq!(anchors.len(), case_count);
}

#[test]
fn tutorial_results_are_deterministic() {
    let mut first = serde_json::to_value(run_with_large_stack(run_all).expect("first run"))
        .expect("first JSON");
    let mut second = serde_json::to_value(run_with_large_stack(run_all).expect("second run"))
        .expect("second JSON");
    // Attempt duration is wall-clock telemetry and naturally differs between runs.
    omit_execution_durations(&mut first);
    omit_execution_durations(&mut second);
    assert_eq!(
        first,
        second,
        "first difference: {}",
        first_difference(&first, &second, "$")
    );
}

fn omit_execution_durations(value: &mut Value) {
    match value {
        Value::Array(values) => values.iter_mut().for_each(omit_execution_durations),
        Value::Object(fields) => {
            fields.remove("executionDurationMs");
            fields.values_mut().for_each(omit_execution_durations);
        }
        _ => {}
    }
}

fn first_difference(left: &Value, right: &Value, path: &str) -> String {
    match (left, right) {
        (Value::Array(left), Value::Array(right)) => {
            if left.len() != right.len() {
                return format!("{path} length {} != {}", left.len(), right.len());
            }
            for (index, (left, right)) in left.iter().zip(right).enumerate() {
                let child = first_difference(left, right, &format!("{path}[{index}]"));
                if child != "equal" {
                    return child;
                }
            }
            "equal".to_string()
        }
        (Value::Object(left), Value::Object(right)) => {
            let keys = left.keys().chain(right.keys()).collect::<BTreeSet<_>>();
            for key in keys {
                match (left.get(key), right.get(key)) {
                    (Some(left), Some(right)) => {
                        let child = first_difference(left, right, &format!("{path}.{key}"));
                        if child != "equal" {
                            return child;
                        }
                    }
                    (Some(left), None) => {
                        return format!("{path}.{key}: left={left}, right=<missing>");
                    }
                    (None, Some(right)) => {
                        return format!("{path}.{key}: left=<missing>, right={right}");
                    }
                    (None, None) => unreachable!(),
                }
            }
            "equal".to_string()
        }
        _ if left == right => "equal".to_string(),
        _ => format!("{path}: left={left}, right={right}"),
    }
}

#[test]
fn tutorial_output_contains_trace_without_design_document_references() {
    let result = run_with_large_stack(|| run_named("scn-1701-feature-showcase")).expect("showcase");
    assert!(result.passed);
    assert_eq!(result.cases.len(), 2);
    let execution_ids = result
        .cases
        .iter()
        .map(|case| {
            case.actual.output["executionId"]
                .as_str()
                .unwrap_or_default()
                .to_string()
        })
        .collect::<BTreeSet<_>>();
    assert_eq!(execution_ids, BTreeSet::from(["order-42".to_string()]));
    for case in &result.cases {
        assert_eq!(case.actual.output["sharedExecution"], Value::Bool(true));
        assert_eq!(case.actual.output["executionId"], "order-42");
        assert_eq!(case.actual.output["runId"], "run-0");
        // The wait timeout is not due at the logical clock, so it stays scheduled and never fires.
        assert_eq!(case.actual.output["runtime"]["queuePending"], 1);
        assert_eq!(case.actual.output["runtime"]["timersPending"], 1);
        // Without an event sink, delivery records remain queued in the outbox.
        assert!(
            case.actual.output["runtime"]["outboxPending"]
                .as_u64()
                .is_some_and(|pending| pending > 0)
        );
        assert_eq!(
            case.actual.output["runtime"]["scheduler"]["timeoutWakesObserved"],
            0
        );
        assert_eq!(
            case.actual.output["observability"]["logicalNow"],
            "2023-11-14T22:13:20Z"
        );
        assert!(
            case.actual
                .steps
                .iter()
                .any(|step| step.id == "wait-for-approval")
        );
        assert!(
            case.actual
                .steps
                .iter()
                .any(|step| step.id == "resume-after-approval")
        );
        assert!(
            case.actual
                .steps
                .iter()
                .any(|step| step.id == "payment-retry")
        );
        assert!(
            case.actual
                .steps
                .iter()
                .any(|step| step.id == "inventory-cache")
        );
        assert!(case.actual.terminal_result.is_some());
        assert!(!case.actual.events.is_empty());
        assert!(!case.actual.snapshots.is_empty());
        assert!(case.actual.output["finalState"]["status"].is_string());
        assert!(
            case.actual.output["finalSnapshot"]["journalEntries"]
                .as_u64()
                .unwrap_or_default()
                > 0
        );
        let resume = case
            .actual
            .steps
            .iter()
            .find(|step| step.id == "resume-after-approval")
            .expect("approval resume step");
        assert_eq!(
            resume.output.as_ref().expect("resume output")["duplicateIngress"]["duplicate"],
            true
        );
        let cache = case
            .actual
            .steps
            .iter()
            .find(|step| step.id == "inventory-cache")
            .expect("inventory cache step");
        assert_eq!(
            cache.output.as_ref().expect("cache output")["hitAfterWrite"],
            true
        );
        if case.id == "approved-order-completes" {
            assert_eq!(case.actual.output["terminalResult"]["status"], "completed");
            assert_eq!(case.actual.output["finalState"]["status"], "fulfilled");
        } else {
            assert_eq!(
                case.actual.output["terminalResult"]["status"],
                "compensated"
            );
            assert_eq!(case.actual.output["finalState"]["status"], "compensated");
            assert_eq!(
                case.actual.errors.last().expect("fulfillment error").code,
                "FLEKTOR.FULFILLMENT.UNAVAILABLE"
            );
        }
        let tutorial = reporter::render_tutorial(&result);
        assert!(tutorial.contains("source (rust;"));
        assert!(tutorial.contains("observed steps:"));
        assert!(!tutorial.to_ascii_lowercase().contains("rfc"));
        let json = serde_json::to_string(&result).expect("showcase JSON");
        assert!(!json.to_ascii_lowercase().contains("rfc"));
    }
}
