#[cfg(test)]
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
#[cfg(test)]
use serde_json::{Value, json};

#[cfg(test)]
use crate::application::operators::OperatorCatalog;
#[cfg(test)]
use crate::contracts::ports::{AuthorizationPermission, OperatorRegistry};
#[cfg(test)]
use crate::contracts::telemetry::{DecisionTraceLimits, SpanKind, TELEMETRY_SCHEMA};
#[cfg(test)]
use crate::domain::context::Baggage;
#[cfg(test)]
use crate::domain::error::{ERROR_CONTRACT_VERSION, ErrorCode};
#[cfg(test)]
use crate::domain::node::ControlNode;
#[cfg(test)]
use crate::domain::runtime::{MAX_NEGOTIABLE, MIN_INFLIGHT, MIN_NEGOTIABLE, ProtocolCapability};
#[cfg(test)]
use crate::domain::state::RetentionPolicy;
#[cfg(test)]
use crate::domain::utils::{
    DURABLE_SCHEMA_VERSION, ENGINE_PROTOCOL, ENGINE_VERSION, MIGRATION_BARRIER,
    MIN_DURABLE_SCHEMA_VERSION, Version,
};
#[cfg(test)]
use crate::domain::workflow::{DEFINITION_ARTIFACT_SCHEMA_VERSION, LimitSet};

#[cfg(test)]
const MAX_ENTRIES: usize = Baggage::MAX_ENTRIES;
#[cfg(test)]
const MAX_BYTES: usize = Baggage::MAX_BYTES;

#[cfg(test)]
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EngineOperationContract {
    pub name: String,
    pub target: String,
    pub request_type: String,
    pub response_type: String,
    pub idempotent: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EngineCapabilities {
    pub protocol: String,
    pub version: String,
    pub features: Vec<String>,
    pub operators: Vec<String>,
    pub control_nodes: Vec<String>,
    pub operations: Vec<String>,
    pub ports: Vec<String>,
    pub modules: Vec<String>,
}

#[cfg(test)]
pub fn engine_capabilities(registry: &dyn OperatorRegistry) -> EngineCapabilities {
    let mut operators = OperatorCatalog::new(registry)
        .entries()
        .into_iter()
        .map(|entry| entry.descriptor.kind)
        .collect::<Vec<_>>();
    operators.sort();
    EngineCapabilities {
        protocol: ENGINE_PROTOCOL.into(),
        version: ENGINE_VERSION.into(),
        features: vec![
            "durable-execution".into(),
            "signals".into(),
            "durable-promises".into(),
            "promise-composition".into(),
            "queries".into(),
            "updates".into(),
            "children".into(),
            "continue-as-new".into(),
            "schedules".into(),
            "replay".into(),
            "headless-debugging".into(),
            "distributed-layout".into(),
            "blob-references".into(),
            "wasm".into(),
            "plugins".into(),
            "payload-limits".into(),
            "durable-randomness".into(),
            "idempotent-invocations".into(),
            "separate-retention".into(),
            "safe-journal-compaction".into(),
            "durable-schema-migrations".into(),
            "end-to-end-context-propagation".into(),
            "automatic-cross-service-tracing".into(),
            "signed-request-identity".into(),
            "invocation-targets".into(),
            "first-class-kv-state".into(),
            "durable-state-mutation-inbox".into(),
            "state-hydration".into(),
            "scoped-shared-state".into(),
            "restart-from-journal-prefix".into(),
            "portable-snapshots".into(),
            "persistent-virtual-queues".into(),
            "durable-rulebook-limits".into(),
            "fair-scope-scheduler".into(),
            "backlog-admission-shedding".into(),
            "observable-scheduler".into(),
            "queue-observation".into(),
            "fixed-admission".into(),
            "bulkheads".into(),
            "delivery-budgets".into(),
            "poison-replay".into(),
            "runtime-profiles".into(),
            "versioned-secrets".into(),
            "product-scope".into(),
            "authorization-port".into(),
            "stable-trigger-identity".into(),
            "stream-activation-v1".into(),
            "deterministic-build-routing".into(),
        ],
        operators,
        control_nodes: ControlNode::ALL
            .into_iter()
            .map(|node| node.kind().to_owned())
            .collect(),
        operations: operations()
            .iter()
            .map(|operation| operation.name.clone())
            .collect(),
        ports: ports().iter().map(|port| (*port).into()).collect(),
        modules: vec!["engine".into(), "host".into(), "extension".into()],
    }
}

#[cfg(test)]
pub fn operations() -> Vec<EngineOperationContract> {
    [
        (
            "ValidateWorkflow",
            "workflow-document",
            "WorkflowDocument",
            "ValidationReport",
            true,
        ),
        (
            "RunLocal",
            "workflow-run",
            "RunLocalRequest",
            "RunResult",
            false,
        ),
        (
            "StartExecution",
            "workflow-run",
            "StartRequest",
            "InvocationReceipt",
            true,
        ),
        (
            "Send",
            "invocation-target",
            "InvocationRequest",
            "InvocationReceipt",
            true,
        ),
        (
            "Attach",
            "invocation",
            "ExecutionRef",
            "InvocationOutput",
            false,
        ),
        ("Output", "invocation", "ExecutionRef", "OutputState", true),
        (
            "Lookup",
            "invocation-target",
            "LookupInvocationRequest",
            "ExecutionRef",
            true,
        ),
        (
            "LoadState",
            "state-scope",
            "StateHydration",
            "HydratedState",
            true,
        ),
        (
            "FetchState",
            "state-scope",
            "StateFetchRequest",
            "StateLookup",
            true,
        ),
        (
            "GetState",
            "state-scope",
            "ScopedStateKey",
            "StateLookup",
            true,
        ),
        (
            "ListState",
            "state-scope",
            "StateScope",
            "StateKeyPage",
            true,
        ),
        (
            "DiffState",
            "state-scope",
            "ScopedStateKey",
            "StateDiff",
            true,
        ),
        (
            "ApplyStateMutation",
            "state-scope",
            "StateMutation",
            "StateCommit",
            false,
        ),
        (
            "GetExecution",
            "workflow-run",
            "ExecutionRef",
            "ExecutionSnapshot",
            true,
        ),
        (
            "Signal",
            "workflow-run",
            "SignalRequest",
            "ControlResult",
            true,
        ),
        (
            "Query",
            "workflow-run",
            "QueryRequest",
            "ControlResult",
            true,
        ),
        (
            "Update",
            "workflow-run",
            "UpdateRequest",
            "ControlResult",
            true,
        ),
        (
            "Heartbeat",
            "workflow-run",
            "HeartbeatRequest",
            "ControlResult",
            true,
        ),
        (
            "Checkpoint",
            "workflow-run",
            "CheckpointRequest",
            "ControlResult",
            true,
        ),
        (
            "ChildWorkflow",
            "workflow-run",
            "ChildWorkflowRequest",
            "ControlResult",
            true,
        ),
        (
            "ContinueAsNew",
            "workflow-run",
            "ContinueAsNewRequest",
            "ControlResult",
            true,
        ),
        (
            "Schedule",
            "workflow",
            "ScheduleRequest",
            "ScheduleResult",
            true,
        ),
        (
            "Replay",
            "workflow-run",
            "ReplayRequest",
            "ReplayResult",
            true,
        ),
        (
            "InspectPlanner",
            "workflow-document",
            "PlannerInspectionRequest",
            "PlannerInspection",
            true,
        ),
        (
            "ExecutePartial",
            "workflow-run",
            "PartialExecutionRequest",
            "PartialExecutionResult",
            false,
        ),
        (
            "PartitionLayout",
            "workflow-document",
            "PartitionLayoutRequest",
            "LayoutPartitions",
            true,
        ),
        (
            "RecomposeLayout",
            "workflow-document",
            "RecomposeLayoutRequest",
            "LayoutData",
            true,
        ),
        (
            "Capabilities",
            "engine",
            "Empty",
            "EngineCapabilities",
            true,
        ),
        ("Catalog", "engine", "Empty", "EngineCatalog", true),
        ("Quiesce", "engine", "Empty", "Empty", true),
        ("Drain", "engine", "DrainRequest", "DrainResult", true),
        ("Cancel", "workflow-run", "Empty", "Empty", true),
        (
            "PreviewRestart",
            "workflow-run",
            "PreviewRestartRequest",
            "ReusePlan",
            true,
        ),
        (
            "EvaluatePolicyBatch",
            "engine",
            "EvaluatePolicyBatchRequest",
            "PolicyBatchReport",
            true,
        ),
        (
            "RestartFromPrefix",
            "workflow-run",
            "RestartFromPrefixRequest",
            "RestartLink",
            true,
        ),
        (
            "RestartAsNew",
            "workflow-run",
            "RestartAsNewRequest",
            "RestartReceipt",
            true,
        ),
        (
            "PreviewReset",
            "workflow-run",
            "PreviewResetRequest",
            "PreviewResetResponse",
            true,
        ),
        (
            "ResetToPoint",
            "workflow-run",
            "ResetToPointRequest",
            "RestartReceipt",
            true,
        ),
        (
            "SnapshotRepository",
            "engine",
            "SnapshotRequest",
            "SnapshotReport",
            true,
        ),
        ("VQueue", "engine", "QueueRequest", "QueueReceipt", true),
        (
            "LimitPort",
            "engine",
            "PermitRequest",
            "PermitOutcome",
            true,
        ),
        (
            "FairScheduler",
            "engine",
            "SchedulerState",
            "SchedulingDecision",
            true,
        ),
        (
            "BacklogPolicy",
            "engine",
            "BacklogRequest",
            "AdmissionDecision",
            true,
        ),
        (
            "VQueueSchedulerStatus",
            "engine",
            "QueueStatusRequest",
            "SchedulingStatus",
            true,
        ),
        (
            "QueueObservation",
            "engine",
            "QueueObservationRequest",
            "QueueObservationSnapshot",
            true,
        ),
        (
            "QueueDeepHealth",
            "engine",
            "QueueObservationRequest",
            "QueueHealth",
            true,
        ),
        (
            "ReplayPoison",
            "engine",
            "PoisonReplayRequest",
            "PoisonReplayReceipt",
            true,
        ),
    ]
    .into_iter()
    .map(
        |(name, target, request_type, response_type, idempotent)| EngineOperationContract {
            name: name.into(),
            target: target.into(),
            request_type: request_type.into(),
            response_type: response_type.into(),
            idempotent,
        },
    )
    .collect()
}

#[cfg(test)]
pub fn ports() -> Vec<&'static str> {
    vec![
        "http",
        "python",
        "workflow",
        "timer",
        "scheduler",
        "events",
        "promises",
        "cache",
        "blobStore",
        "cacheControl",
        "circuitBreaker",
        "secrets",
        "store",
        "queue",
        "consumer",
        "clock",
        "idGenerator",
        "workerStream",
        "eventSink",
        "plugin",
        "retention",
        "identityVerifier",
        "identitySigner",
        "asset_registry",
        "entityStore",
        "entityInbox",
        "entityCommandOutbox",
        "stateStore",
        "state",
        "invocations",
        "snapshotRepository",
        "vqueue",
        "limit",
        "authorization",
        "definitionTrustRoot",
        "queueObservation",
        "admission",
        "schema_registry",
    ]
}

#[cfg(test)]
pub fn error_codes() -> Vec<&'static str> {
    ErrorCode::ALL.into_iter().map(ErrorCode::as_str).collect()
}

#[cfg(test)]
pub fn engine_contract_artifact_for(registry: &dyn OperatorRegistry) -> Value {
    let catalog = OperatorCatalog::new(registry).entries();
    let capabilities = engine_capabilities(registry);
    let mut artifact = BTreeMap::new();
    artifact.insert("protocol", json!(ENGINE_PROTOCOL));
    artifact.insert(
        "protocol_negotiation",
        json!({
            "minNegotiable": MIN_NEGOTIABLE,
            "maxNegotiable": MAX_NEGOTIABLE,
            "minInFlight": MIN_INFLIGHT,
            "capabilities": ProtocolCapability::ALL
        }),
    );
    artifact.insert("engine_version", json!(ENGINE_VERSION));
    artifact.insert("durable_schema_version", json!(DURABLE_SCHEMA_VERSION));
    artifact.insert("error_contract_version", json!(ERROR_CONTRACT_VERSION));
    artifact.insert(
        "limits",
        serde_json::to_value(LimitSet::default().normalize().expect("default limits"))
            .expect("limits serialize"),
    );
    artifact.insert(
        "min_durable_schema_version",
        json!(MIN_DURABLE_SCHEMA_VERSION),
    );
    artifact.insert("migration_barrier", json!(MIGRATION_BARRIER));
    artifact.insert(
        "context",
        json!({
            "principal": {
                "kinds": ["user", "service", "system", "delegated"],
                "anonymousSubject": "anonymous"
            },
            "baggage": {
                "maxEntries": MAX_ENTRIES,
                "maxBytes": MAX_BYTES,
                "truncation": "lexicographic"
            },
            "headers": {"denyByDefault": true}
        }),
    );
    artifact.insert(
        "authorization",
        json!({
            "scope": ["organizationId", "projectId", "environment"],
            "permissions": AuthorizationPermission::ALL
                .into_iter()
                .map(AuthorizationPermission::as_str)
                .collect::<Vec<_>>(),
            "adminPermissions": AuthorizationPermission::ADMIN
                .into_iter()
                .map(AuthorizationPermission::as_str)
                .collect::<Vec<_>>(),
            "mode": ["disabled", "protected"],
            "failureMode": "deny",
            "decision": {
                "outcomes": ["allow", "deny"],
                "requiresDecisionId": true,
                "requiresPolicyRevision": true,
                "resource": ["kind", "id"]
            },
            "identity": {
                "claims": ["kid", "jti", "iss", "aud", "iat", "nbf", "exp", "scope"],
                "algorithm": "HMAC-SHA256",
                "maxLifetimeSeconds": 60,
                "defaultLifetimeSeconds": 30,
                "clockSkewSeconds": 5
            },
            "replay": {
                "key": "issuer+jti",
                "reservation": "atomic_until_expiry_plus_clock_skew",
                "failureMode": "deny"
            }
        }),
    );
    artifact.insert(
        "definitions",
        json!({
            "artifactSchemaVersion": DEFINITION_ARTIFACT_SCHEMA_VERSION,
            "digest": {"algorithm": "sha256", "format": "sha256:<64-lowercase-hex>"},
            "lifecycle": ["staged", "validated", "trusted"],
            "trustPolicy": ["optional", "required"],
            "signature": {
                "algorithm": "Ed25519",
                "covers": ["digest", "productScope", "schemaVersion"],
                "invalidSignature": "reject"
            },
            "binding": ["scope", "definitionId", "version", "digest"],
            "latestResolution": "forbidden_in_execution_hot_path"
        }),
    );
    artifact.insert(
        "telemetry",
        json!({
            "schema": TELEMETRY_SCHEMA,
            "spanKinds": SpanKind::ALL
                .iter()
                .map(|kind| kind.as_str())
                .collect::<Vec<_>>(),
            "replay": {
                "marked": true,
                "linksOriginal": true,
                "reusesSpanIds": false
            },
            "metricLabelsExclude": ["execution_id", "invocation_id", "run_id", "trace_id"]
        }),
    );
    artifact.insert(
        "decisionTrace",
        json!({
            "eventType": "decision_evaluated",
            "levels": ["OFF", "SUMMARY", "FULL"],
            "summary": ["asset", "decision", "matchedRules", "durationMs", "typedError"],
            "full": ["evaluatedRules", "inputHash"],
            "redaction": "engine_owned",
            "durable": false,
            "replay": "reconstruct_from_journal",
            "limits": serde_json::to_value(DecisionTraceLimits::default()).expect("decision trace limits serialize")
        }),
    );
    artifact.insert(
        "coordination",
        json!({
            "message": ["messageId", "scope", "name", "correlationKey", "payload", "expiresAt"],
            "resolution": ["resolve", "reject"],
            "statuses": ["created", "deduplicated", "conflict", "expired"],
            "persistence": "journal_plus_recoverable_outbox",
            "replay": "consume_persisted_match",
            "latestResolution": "forbidden_in_execution_hot_path"
        }),
    );
    artifact.insert(
        "recovery",
        json!({
            "mode": "restart_as_new",
            "originalJournal": "immutable",
            "requiresDefinitionDigest": true,
            "idempotencyKey": "required"
        }),
    );
    artifact.insert(
        "restrictedOperators",
        json!({
            "default": "deny",
            "execution": "host_or_plugin_only",
            "requires": ["capability", "pinnedTool", "provenanceReceipt"],
            "secrets": "redacted"
        }),
    );
    artifact.insert(
        "humanWork",
        json!({
            "states": ["awaiting", "claimed", "completed", "rejected", "expired", "cancelled"],
            "gate": "same_durable_human_task_primitive",
            "formVersion": "pinned"
        }),
    );
    artifact.insert(
        "batching",
        json!({
            "triggerPolicy": ["batch", "debounce"],
            "fanout": "bounded_matrix_over_for_each",
            "scheduler": "rule_book_only"
        }),
    );
    artifact.insert(
        "visibility",
        json!({
            "history": "stable_sequence",
            "archive": "export_and_resend",
            "query": "bounded_language_neutral_ast",
            "payload": "redacted_by_default"
        }),
    );
    artifact.insert(
        "retention",
        serde_json::to_value(RetentionPolicy::default()).expect("retention policy serialize"),
    );
    artifact.insert("workflow_api_version", json!(Version::init()));
    artifact.insert(
        "capabilities",
        serde_json::to_value(capabilities).expect("capabilities serialize"),
    );
    artifact.insert(
        "operations",
        serde_json::to_value(operations()).expect("operations serialize"),
    );
    artifact.insert("errors", json!(error_codes()));
    artifact.insert(
        "unknown_error_fallback",
        json!({
            "wireType": "u32",
            "preserveRawValue": true,
            "name": "UNKNOWN_WIRE_ERROR"
        }),
    );
    artifact.insert("ports", json!(ports()));
    artifact.insert(
        "catalog",
        serde_json::to_value(catalog).expect("catalog serialize"),
    );
    artifact.insert("schemas", json!({
        "workflow": OperatorCatalog::new(registry).dsl_schema(),
        "delivery": {
            "budget": {
                "maxDeliveries": 5,
                "maxElapsedSeconds": 300,
                "maxRetryDelaySeconds": 30
            },
            "statuses": ["ready", "claimed", "running", "committed", "delayed", "poison"],
            "retryHints": ["retryAfter", "doNotRetry"],
            "idempotency": "sha256:stable-execution-invocation-transition"
        },
        "module_manifest": {
            "type": "object",
            "required": ["name", "version", "kind", "provides", "requires", "ports", "capabilities", "protocol"]
        }
    }));
    serde_json::to_value(artifact).expect("contract artifact serialize")
}

#[cfg(test)]
mod tests {
    use crate::application::operators::BuiltinOperators;
    use crate::contract_engine::artifact::{
        ENGINE_PROTOCOL, ENGINE_VERSION, engine_capabilities, engine_contract_artifact_for,
        error_codes, operations, ports,
    };
    use crate::contracts::ports::AuthorizationPermission;
    use serde_json::Value;
    use std::collections::BTreeSet;

    #[test]
    fn contract_catalogs_have_unique_operations_ports_and_error_codes() {
        // Arrange

        // Act
        let operation_names = operations()
            .into_iter()
            .map(|operation| operation.name)
            .collect::<Vec<_>>();
        let port_names = ports();
        let error_names = error_codes();

        // Assert
        assert!(!operation_names.is_empty());
        assert_eq!(
            operation_names.len(),
            operation_names.iter().collect::<BTreeSet<_>>().len()
        );
        assert_eq!(
            port_names.len(),
            port_names.iter().collect::<BTreeSet<_>>().len()
        );
        assert_eq!(
            error_names.len(),
            error_names.iter().collect::<BTreeSet<_>>().len()
        );
    }

    #[test]
    fn administrative_permission_catalog_matches_the_contract_source() {
        // Arrange
        let source: Value =
            serde_json::from_str(include_str!("../../../../contracts/1.0.0/operations.json"))
                .expect("operations catalog is valid JSON");
        let expected = source["adminPermissions"]
            .as_array()
            .expect("admin permissions are present")
            .iter()
            .map(|permission| {
                permission["name"]
                    .as_str()
                    .expect("permission name is a string")
            })
            .collect::<Vec<_>>();

        // Act
        let actual = AuthorizationPermission::ADMIN.map(AuthorizationPermission::as_str);

        // Assert
        assert_eq!(actual.as_slice(), expected);
        assert_eq!(AuthorizationPermission::ALL.len(), 9);
    }

    #[test]
    fn engine_capabilities_and_artifact_share_the_registry_catalog() {
        // Arrange
        let registry = BuiltinOperators::with_builtins().expect("builtin registry");

        // Act
        let capabilities = engine_capabilities(&registry);
        let artifact = engine_contract_artifact_for(&registry);

        // Assert
        assert_eq!(capabilities.operations.len(), operations().len());
        assert_eq!(capabilities.ports.len(), ports().len());
        assert!(
            capabilities
                .operators
                .windows(2)
                .all(|pair| pair[0] <= pair[1])
        );
        assert_eq!(artifact["protocol"], ENGINE_PROTOCOL);
        assert_eq!(artifact["engine_version"], ENGINE_VERSION);
        assert_eq!(
            artifact["authorization"]["permissions"]
                .as_array()
                .unwrap()
                .len(),
            9
        );
        let admin_permissions = artifact["authorization"]["adminPermissions"]
            .as_array()
            .expect("admin permissions are an array");
        assert_eq!(admin_permissions.len(), 25);
        assert_eq!(
            admin_permissions[19].as_str(),
            Some("execution.migrate.plan")
        );
        assert!(
            admin_permissions
                .iter()
                .any(|permission| permission.as_str() == Some("execution.bulk"))
        );
        assert!(
            admin_permissions
                .iter()
                .any(|permission| permission.as_str() == Some("execution.terminate"))
        );
        assert_eq!(
            artifact["operations"].as_array().unwrap().len(),
            operations().len()
        );
    }
}
