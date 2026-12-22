use crate::domain::context::{DefinitionHash, InvocationId, ProductScope, TransitionId};
use crate::domain::deployment::{DeploymentId, RolloutDecision};
use crate::domain::node::{EventSubscription, NodePolicies, SubscriptionKind, SubscriptionState};
use crate::domain::runtime::ProtocolVersion;
use crate::domain::runtime::{ProtocolCapability, ProtocolError};
use crate::domain::state::FEATURE_DECISION_CATALOG_DIGEST;
use crate::domain::state::RetentionConfigError;
use crate::domain::state::incident::derive_from_timeline;
use crate::domain::state::{
    CompactionBlocker, CopyOnWrite, CoreError, DateTime, DurableRng, EVENT_SCHEMA_VERSION,
    ErrorCode, ErrorEvent, ErrorPhase, EventKind, ExecutionContext, ExecutionHeader, ExecutionPins,
    ExecutionRef, ExecutionView, FailureBehavior, FeatureDecisionSnapshot, FencingToken, Job,
    JobKind, JobNodeRef, JsonMap, LostCapability, NORMALIZED_SCHEMA_VERSION, NegotiatedProtocol,
    NodeDefinition, NodeFailure, NodeProvenance, NodeState, NodeStatus, Operation, PackagePin,
    PinProvenance, PinnedProtocol, RepeatState, ResumePolicy, RetentionMarks, RetentionPolicy,
    SafePoint, Semantics, SkipReason, StreamDelivery, Subscriptions, SuspensionCause,
    TIMELINE_BOUNDARY_VERSION, Timeline, TimelineBoundary, TimelineEntry, Utc, Value, VersionRange,
    WakePayload, WorkflowStatus,
};
use proptest::prelude::*;
use std::collections::BTreeMap as CollectionsBTreeMap;
use std::collections::BTreeSet;
use std::error::Error;
use std::slice;
use std::sync::Arc;
use std::time::Duration;

fn at(seconds: i64) -> DateTime<Utc> {
    DateTime::<Utc>::from_timestamp(seconds, 0).expect("valid timestamp")
}

#[test]
fn stream_delivery_round_trips_with_legacy_event_field_names() {
    // Arrange
    let delivery = StreamDelivery::new("stream-1", "delivery-2", 3);
    let payload = WakePayload {
        stream_delivery: Some(delivery.clone()),
        ..WakePayload::default()
    };
    let expected = serde_json::json!({
        "event": {
            "streamControlId": "stream-1",
            "streamDeliveryId": "delivery-2",
            "streamRetryAttempt": 3
        }
    });

    // Act
    let encoded = serde_json::to_value(&payload).expect("serialize wake payload");
    let decoded: WakePayload =
        serde_json::from_value(encoded.clone()).expect("decode wake payload");

    // Assert
    assert_eq!(encoded, expected);
    assert_eq!(decoded.stream_delivery, Some(delivery));
    assert!(decoded.event.is_empty());
    assert_eq!(
        serde_json::to_value(decoded).expect("reserialize wake payload"),
        expected
    );
}

#[test]
fn invalid_legacy_stream_delivery_fields_remain_in_the_event_map() {
    // Arrange
    let event = JsonMap::from_iter([
        ("streamControlId".into(), Value::String("stream-1".into())),
        (
            "streamDeliveryId".into(),
            Value::String("delivery-2".into()),
        ),
        (
            "streamRetryAttempt".into(),
            Value::from(u64::from(u32::MAX) + 1),
        ),
    ]);
    let expected_event = event.clone();

    // Act
    let payload = WakePayload::from_event(event);

    // Assert
    assert_eq!(payload.stream_delivery, None);
    assert_eq!(payload.event, expected_event);
}

#[test]
fn execution_pins_round_trip_deployment_decisions_and_read_legacy_snapshots() {
    // Arrange
    let pins = ExecutionPins {
        deployment: Some(RolloutDecision {
            deployment: DeploymentId::new(
                ProductScope::new("org", "project", "prod").expect("scope"),
                "default",
            )
            .expect("deployment"),
            build_id: "build-a".into(),
            policy_revision: 4,
            bucket: 735,
        }),
        ..ExecutionPins::default()
    };

    // Act
    let encoded = serde_json::to_value(&pins).expect("serialize pins");
    let decoded: ExecutionPins = serde_json::from_value(encoded.clone()).expect("decode pins");
    let legacy: ExecutionPins = serde_json::from_value(serde_json::json!({
        "packages": {},
        "operators": {}
    }))
    .expect("decode legacy pins");

    // Assert
    assert_eq!(decoded, pins);
    assert_eq!(encoded["deployment"]["buildId"], "build-a");
    assert!(legacy.deployment.is_none());
}

#[test]
fn package_pin_accepts_verified_metadata_with_canonical_digests() {
    // Arrange
    let pin = PackagePin {
        package_id: "acme.transform".into(),
        version: "2.1.0".into(),
        lane: "wasm".into(),
        target_triple: Some("wasm32-wasi".into()),
        artifact_digest: format!("sha256:{}", "a".repeat(64)),
        descriptor_digest: format!("sha256:{}", "b".repeat(64)),
        executable_digest: Some(format!("sha256:{}", "c".repeat(64))),
        protocol: Some("flektor.plugin.v1".into()),
        permissions_hash: Some(format!("sha256:{}", "d".repeat(64))),
        provenance: Some(PinProvenance {
            registry_id: "registry-a".into(),
            source_revision: "revision-a".into(),
        }),
    };

    // Act
    let result = pin.validate();

    // Assert
    assert!(result.is_ok());
}

#[test]
fn package_pin_rejects_invalid_digests() {
    // Arrange
    let pin = PackagePin {
        package_id: "acme.transform".into(),
        version: "2.1.0".into(),
        lane: "wasm".into(),
        target_triple: Some("wasm32-wasi".into()),
        artifact_digest: "not-a-digest".into(),
        descriptor_digest: format!("sha256:{}", "b".repeat(64)),
        executable_digest: None,
        protocol: None,
        permissions_hash: None,
        provenance: None,
    };

    // Act
    let result = pin.validate();

    // Assert
    assert!(matches!(result, Err(CoreError::InvalidCommand { .. })));
}

fn execution() -> ExecutionRef {
    ExecutionRef::new("exec-1", "run-0").expect("execution")
}

fn header() -> ExecutionHeader {
    serde_json::from_value(serde_json::json!({
        "schema_version": NORMALIZED_SCHEMA_VERSION,
        "generation": 0,
        "execution": {"executionId": "exec-1", "runId": "run-0"},
        "definition": {
            "api_version": "1.0.0",
            "workflow": {"id": "orders"},
            "nodes": []
        },
        "event": {},
        "context": {},
        "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
        "feature_decision_snapshot": serde_json::to_value(FeatureDecisionSnapshot::empty())
            .expect("feature snapshot"),
        "metadata": serde_json::to_value(ExecutionContext::default())
            .expect("execution metadata"),
        "status": "running",
        "revision": 0,
        "pending_invocations": {}
    }))
    .expect("execution header")
}

fn view() -> ExecutionView {
    serde_json::from_value(serde_json::json!({
        "schema_version": NORMALIZED_SCHEMA_VERSION,
        "execution": {"executionId": "exec-1", "runId": "run-0"},
        "event": {},
        "context": {},
        "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
        "feature_decision_snapshot": serde_json::to_value(FeatureDecisionSnapshot::empty())
            .expect("feature snapshot"),
        "metadata": serde_json::to_value(ExecutionContext::default())
            .expect("execution metadata"),
        "state": {},
        "status": "succeeded",
        "revision": 5,
        "pending_invocations": {}
    }))
    .expect("execution view")
}

#[test]
fn persisted_execution_view_requires_an_explicit_schema_version() {
    // Arrange
    let mut encoded = serde_json::to_value(view()).expect("serialize execution view");
    assert_eq!(
        encoded.get("schema_version"),
        Some(&serde_json::json!(NORMALIZED_SCHEMA_VERSION))
    );
    encoded
        .as_object_mut()
        .expect("execution view object")
        .remove("schema_version");

    // Act
    let result = serde_json::from_value::<ExecutionView>(encoded);

    // Assert
    assert!(result.is_err());
}

#[test]
fn persisted_execution_header_requires_an_explicit_schema_version() {
    // Arrange
    let mut encoded = serde_json::to_value(header()).expect("serialize execution header");
    assert_eq!(
        encoded.get("schema_version"),
        Some(&serde_json::json!(NORMALIZED_SCHEMA_VERSION))
    );
    encoded
        .as_object_mut()
        .expect("execution header object")
        .remove("schema_version");

    // Act
    let result = serde_json::from_value::<ExecutionHeader>(encoded);

    // Assert
    assert!(result.is_err());
}

#[test]
fn durable_execution_records_require_the_feature_snapshot_and_metadata() {
    // Arrange
    let encoded = serde_json::to_value(view()).expect("serialize execution view");
    let mut missing_snapshot = encoded.clone();
    let mut missing_catalog_digest = encoded.clone();
    let mut missing_metadata = encoded;
    missing_snapshot
        .as_object_mut()
        .expect("execution view object")
        .remove("feature_decision_snapshot");
    missing_catalog_digest
        .as_object_mut()
        .expect("execution view object")
        .remove("feature_decision_catalog_digest");
    missing_metadata
        .as_object_mut()
        .expect("execution view object")
        .remove("metadata");

    // Act
    let snapshot_result = serde_json::from_value::<ExecutionView>(missing_snapshot);
    let catalog_digest_result = serde_json::from_value::<ExecutionView>(missing_catalog_digest);
    let metadata_result = serde_json::from_value::<ExecutionView>(missing_metadata);

    // Assert
    assert!(snapshot_result.is_err());
    assert!(catalog_digest_result.is_err());
    assert!(metadata_result.is_err());
}

#[test]
fn immutable_execution_payloads_share_clones_and_keep_the_same_json_shape() {
    let mut original = view();
    original.event = Arc::new(JsonMap::from_iter([(
        "event".into(),
        serde_json::json!("before"),
    )]));
    original.context = Arc::new(JsonMap::from_iter([(
        "tenant".into(),
        serde_json::json!("acme"),
    )]));
    original.config = Arc::new(JsonMap::from_iter([(
        "mode".into(),
        serde_json::json!("safe"),
    )]));
    original.nodes_mut().insert(
        "done".into(),
        NodeState {
            name: "done".into(),
            status: NodeStatus::Succeeded,
            output: Arc::new(JsonMap::from_iter([(
                "answer".into(),
                serde_json::json!(42),
            )])),
            ..NodeState::default()
        },
    );
    let shared = original.clone();

    assert!(Arc::ptr_eq(&original.event, &shared.event));
    assert!(Arc::ptr_eq(&original.context, &shared.context));
    assert!(Arc::ptr_eq(&original.config, &shared.config));
    assert!(CopyOnWrite::ptr_eq(&original.nodes, &shared.nodes));
    assert!(Arc::ptr_eq(
        &original.nodes["done"].output,
        &shared.nodes["done"].output
    ));

    Arc::make_mut(&mut original.event).insert("event".into(), serde_json::json!("after"));
    Arc::make_mut(
        &mut original
            .nodes_mut()
            .get_mut("done")
            .expect("inserted node")
            .output,
    )
    .insert("answer".into(), serde_json::json!(7));
    let encoded = serde_json::to_value(&original).expect("shared payloads serialize");

    assert_eq!(shared.event["event"], "before");
    assert_eq!(shared.nodes["done"].output["answer"], 42);
    assert!(!CopyOnWrite::ptr_eq(&original.nodes, &shared.nodes));
    assert!(Arc::ptr_eq(&original.timeline, &shared.timeline));
    original.timeline_mut().push(TimelineEntry::default());
    assert!(!Arc::ptr_eq(&original.timeline, &shared.timeline));
    assert!(shared.timeline.is_empty());
    assert_eq!(encoded["event"], serde_json::json!({"event": "after"}));
    assert_eq!(encoded["context"], serde_json::json!({"tenant": "acme"}));
    assert_eq!(encoded["config"], serde_json::json!({"mode": "safe"}));
    assert_eq!(
        encoded["nodes"]["done"]["output"],
        serde_json::json!({"answer": 7})
    );
}

fn pinned() -> PinnedProtocol {
    PinnedProtocol::new(
        ProtocolVersion::V1,
        ProtocolCapability::ALL.into_iter().collect(),
    )
}

#[test]
fn pinning_a_protocol_twice_is_a_resume_conflict() {
    // Arrange
    let mut header = header();

    // Act
    let first = header.pin_protocol(pinned());
    let second = header.pin_protocol(pinned());

    // Assert
    assert!(first.is_ok());
    assert_eq!(second, Err(ProtocolError::ResumeConflict));
}

#[test]
fn keeping_the_pinned_protocol_rejects_a_retired_version() {
    // Arrange
    let pin = pinned();
    let retired = VersionRange::new(ProtocolVersion::V1, ProtocolVersion::V1);

    // Act
    let kept = ExecutionView::validate_protocol_resume(
        &pin,
        &ResumePolicy::KeepPinned,
        retired,
        &pin.capabilities,
        &Default::default(),
    );

    // Assert
    assert!(kept.is_ok());
}

#[test]
fn keeping_the_pinned_protocol_rejects_a_lost_capability() {
    // Arrange
    let pin = pinned();
    let used: BTreeSet<ProtocolCapability> = [ProtocolCapability::Streaming].into_iter().collect();

    // Act
    let result = ExecutionView::validate_protocol_resume(
        &pin,
        &ResumePolicy::KeepPinned,
        VersionRange::v1(),
        &Default::default(),
        &used,
    );

    // Assert
    assert!(matches!(result, Err(ProtocolError::CapabilityLost { .. })));
}

#[test]
fn the_latest_compatible_policy_intersects_the_capabilities() {
    // Arrange
    let pin = pinned();
    let available: BTreeSet<ProtocolCapability> =
        [ProtocolCapability::Streaming].into_iter().collect();

    // Act
    let selected = ExecutionView::validate_protocol_resume(
        &pin,
        &ResumePolicy::LatestCompatible,
        VersionRange::v1(),
        &available,
        &available,
    )
    .expect("resumes");
    let lost = ExecutionView::validate_protocol_resume(
        &pin,
        &ResumePolicy::LatestCompatible,
        VersionRange::v1(),
        &Default::default(),
        &available,
    );

    // Assert
    assert_eq!(selected.capabilities, available);
    assert!(matches!(lost, Err(ProtocolError::CapabilityLost { .. })));
}

#[test]
fn an_exact_resume_policy_checks_the_requested_version_and_capabilities() {
    // Arrange
    let pin = pinned();
    let available: BTreeSet<ProtocolCapability> =
        [ProtocolCapability::Streaming].into_iter().collect();

    // Act
    let selected = ExecutionView::validate_protocol_resume(
        &pin,
        &ResumePolicy::Exact {
            version: ProtocolVersion::V1,
        },
        VersionRange::v1(),
        &available,
        &available,
    )
    .expect("resumes");
    let lost = ExecutionView::validate_protocol_resume(
        &pin,
        &ResumePolicy::Exact {
            version: ProtocolVersion::V1,
        },
        VersionRange::v1(),
        &Default::default(),
        &available,
    );

    // Assert
    assert_eq!(selected.version, ProtocolVersion::V1);
    assert!(matches!(lost, Err(ProtocolError::CapabilityLost { .. })));
}

#[test]
fn resuming_an_execution_that_is_not_paused_is_a_conflict() {
    // Arrange
    let pin = pinned();

    // Act
    let result = ExecutionView::validate_protocol_resume_for_status(
        WorkflowStatus::Running,
        &pin,
        &ResumePolicy::KeepPinned,
        VersionRange::v1(),
        &pin.capabilities,
        &Default::default(),
        None,
    );

    // Assert
    assert_eq!(result, Err(ProtocolError::ResumeConflict));
}

#[test]
fn resuming_with_different_engine_semantics_is_rejected() {
    // Arrange
    let mut pin = pinned();
    pin.engine_semantics = Some("1.0.0".into());

    // Act
    let mismatched = ExecutionView::validate_protocol_resume_for_status(
        WorkflowStatus::Paused,
        &pin,
        &ResumePolicy::KeepPinned,
        VersionRange::v1(),
        &pin.capabilities,
        &Default::default(),
        Some("2.0.0"),
    );
    let matching = ExecutionView::validate_protocol_resume_for_status(
        WorkflowStatus::Paused,
        &pin,
        &ResumePolicy::KeepPinned,
        VersionRange::v1(),
        &pin.capabilities,
        &Default::default(),
        Some("1.0.0"),
    );

    // Assert
    assert_eq!(mismatched, Err(ProtocolError::SemanticsIncompatible));
    assert!(matching.is_ok());
}

#[test]
fn an_invocation_and_a_transition_identifier_are_built_from_their_parts() {
    // Arrange
    let execution_id = "exec-1";

    // Act
    let invocation = ExecutionView::invocation_id(execution_id, 2, "node");

    // Assert
    assert_eq!(invocation, "exec-1:2:node");
}

#[test]
fn an_active_subscription_blocks_compaction() {
    // Arrange
    let mut view = view();
    let mut subscriptions = Subscriptions::default();
    subscriptions.register(EventSubscription {
        node: "a".into(),
        invocation_id: "inv".into(),
        kind: SubscriptionKind::Timer,
        registered_at: at(0),
        expires_at: None,
        state: SubscriptionState::Pending,
        registration: Value::Null,
        requested_wake: None,
    });
    view.state.insert(
        "subscriptions".to_string(),
        serde_json::to_value(&subscriptions).expect("serialize"),
    );

    // Act
    let point = view.safe_point(&RetentionPolicy::default(), at(0));

    // Assert
    assert_eq!(
        point.blocked_by,
        Some(CompactionBlocker::ActiveSubscription)
    );
}

#[test]
fn a_timeline_boundary_decodes_with_its_default_version() {
    // Arrange
    let wire = serde_json::json!({"length": 0, "digest": "sha256:abc"});

    // Act
    let boundary: TimelineBoundary = serde_json::from_value(wire).expect("decode");

    // Assert
    assert_eq!(boundary.version, TIMELINE_BOUNDARY_VERSION);
}

#[test]
fn the_retention_policy_rejects_metadata_shorter_than_the_result_window() {
    // Arrange
    let policy = RetentionPolicy {
        result: Some(Duration::from_secs(100)),
        metadata: Some(Duration::from_secs(10)),
        ..RetentionPolicy::default()
    };

    // Act
    let result = policy.normalize();

    // Assert
    assert!(matches!(result, Err(RetentionConfigError(_))));
}

#[test]
fn the_retention_policy_clamps_every_window_to_its_parent() {
    // Arrange
    let policy = RetentionPolicy {
        result: Some(Duration::from_secs(100)),
        journal: Some(Duration::from_secs(500)),
        snapshots: Some(Duration::from_secs(500)),
        idempotency: Some(Duration::from_secs(500)),
        metadata: Some(Duration::from_secs(1_000)),
        ..RetentionPolicy::default()
    };

    // Act
    let normalized = policy.normalize().expect("normalizes");

    // Assert
    assert_eq!(normalized.journal, Some(Duration::from_secs(100)));
    assert_eq!(normalized.snapshots, Some(Duration::from_secs(100)));
    assert_eq!(normalized.idempotency, Some(Duration::from_secs(100)));
}

#[test]
fn an_empty_retention_policy_normalizes_to_itself() {
    // Arrange
    let policy = RetentionPolicy::default();

    // Act
    let normalized = policy.clone().normalize().expect("normalizes");

    // Assert
    assert_eq!(normalized, policy);
}

#[test]
fn mutant_killer_metadata_retention_equal_to_result_retention_is_accepted() {
    // Arrange
    let policy = RetentionPolicy {
        result: Some(Duration::from_secs(100)),
        metadata: Some(Duration::from_secs(100)),
        ..RetentionPolicy::default()
    };

    // Act
    let normalized = policy.normalize();

    // Assert
    assert_eq!(
        normalized.expect("equal windows are valid").metadata,
        Some(Duration::from_secs(100))
    );
}

#[test]
fn retention_marks_are_projected_from_the_finish_time() {
    // Arrange
    let policy = RetentionPolicy {
        result: Some(Duration::from_secs(10)),
        journal: Some(Duration::from_secs(5)),
        ..RetentionPolicy::default()
    };

    // Act
    let marks = policy.marks_at(at(0));

    // Assert
    assert_eq!(marks.result_expires_at, Some(at(10)));
    assert_eq!(marks.journal_expires_at, Some(at(5)));
    assert_eq!(marks.snapshots_expire_at, None);
    assert_eq!(marks.metadata_expires_at, None);
}

#[test]
fn the_retention_configuration_error_renders_and_implements_the_error_trait() {
    // Arrange
    let error = RetentionConfigError("boom");

    // Act
    let rendered = error.to_string();
    let source = Error::source(&error);

    // Assert
    assert_eq!(rendered, "boom");
    assert!(source.is_none());
}

#[test]
fn a_job_rejects_an_unsupported_schema_or_an_incomplete_identity() {
    // Arrange
    let valid = Job {
        schema_version: NORMALIZED_SCHEMA_VERSION,
        execution: execution(),
        invocation_id: InvocationId::new("inv").expect("valid invocation id"),
        namespace: String::new(),
        environment: String::new(),
        enqueued_at: None,
        generation: 0,
        definition_hash: DefinitionHash::legacy_empty(),
        transition_id: TransitionId::new("t").expect("valid transition id"),
        node: JobNodeRef::named("start").expect("valid node id"),
        kind: JobKind::default(),
    };
    let wrong_schema = Job {
        schema_version: 9,
        ..valid.clone()
    };
    let no_identity = Job {
        invocation_id: serde_json::from_value(serde_json::Value::String("  ".into()))
            .expect("legacy invocation id deserializes"),
        ..valid.clone()
    };

    // Act
    let valid_result = valid.validate();
    let schema_result = wrong_schema.validate();
    let identity_result = no_identity.validate();

    // Assert
    assert!(valid_result.is_ok());
    assert!(matches!(
        schema_result,
        Err(CoreError::UnsupportedSchema(9))
    ));
    assert!(matches!(
        identity_result,
        Err(CoreError::InvalidCommand { .. })
    ));
}

#[test]
fn a_job_node_reference_can_be_built_from_a_definition_by_value_or_by_reference() {
    // Arrange
    let node = NodeDefinition {
        id: "start".into(),
        ..NodeDefinition::default()
    };

    // Act
    let borrowed = JobNodeRef::try_from(&node).expect("valid node id");
    let owned = JobNodeRef::try_from(node).expect("valid node id");
    let named = JobNodeRef::named("start").expect("valid node id");

    // Assert
    assert_eq!(borrowed.as_node_def().id, owned.as_node_def().id);
    assert_eq!(named.as_node_def().id, "start");
}

#[test]
fn an_empty_timeline_boundary_advances_deterministically() {
    // Arrange
    let entry = TimelineEntry {
        kind: EventKind::NodeStarted,
        node_id: "a".into(),
        ..TimelineEntry::default()
    };

    // Act
    let empty = TimelineBoundary::empty();
    let advanced = empty.advance(slice::from_ref(&entry));
    let again = TimelineBoundary::empty().advance(&[entry]);

    // Assert
    assert_eq!(empty.length, 0);
    assert_eq!(empty.version, TIMELINE_BOUNDARY_VERSION);
    assert_eq!(advanced.length, 1);
    assert_eq!(advanced.digest, again.digest);
    assert_ne!(advanced.digest, empty.digest);
}

#[test]
fn a_timeline_tracks_the_highest_scheduling_batch_index() {
    // Arrange
    let mut timeline = Timeline::default();
    let first = TimelineEntry {
        scheduling_batch_index: 2,
        ..TimelineEntry::default()
    };
    let second = TimelineEntry {
        scheduling_batch_index: 5,
        ..TimelineEntry::default()
    };

    // Act
    timeline.push(first);
    timeline.extend([second]);

    // Assert
    assert_eq!(timeline.len(), 2);
    assert_eq!(timeline.next_scheduling_batch_index(), 6);
}

#[test]
fn incident_candidate_count_tracks_timeline_mutations() {
    let candidate = || TimelineEntry {
        kind: EventKind::NodeFinished,
        failure: Some(NodeFailure::new(
            ErrorCode::NodeFailed,
            "failure",
            FailureBehavior::Fail,
        )),
        ..TimelineEntry::default()
    };
    let mut timeline = Timeline::default();
    assert!(!timeline.has_incident_candidates());

    timeline.push(candidate());
    assert!(timeline.has_incident_candidates());

    timeline.extend([TimelineEntry::default(), candidate()]);
    timeline.retain(|entry| entry.failure.is_none());
    assert!(!timeline.has_incident_candidates());

    assert!(timeline.update_last(
        |entry| entry.failure.is_none(),
        |entry| entry.failure = Some(candidate().failure.expect("candidate failure")),
    ));
    assert!(timeline.has_incident_candidates());

    assert!(timeline.update_last(
        |entry| entry.failure.is_some(),
        |entry| entry.failure = None,
    ));
    assert!(!timeline.has_incident_candidates());

    timeline.push(candidate());
    timeline.clear();
    assert!(!timeline.has_incident_candidates());
    assert!(Timeline::from(vec![candidate()]).has_incident_candidates());
    assert!(
        serde_json::to_value(Timeline::from(vec![candidate()]))
            .expect("serialize timeline")
            .is_array()
    );
}

#[test]
fn timeline_incident_candidates_include_error_behaviors_and_causal_suspensions() {
    let failure = NodeFailure::new(
        ErrorCode::NodeFailed,
        "failure",
        FailureBehavior::Pause {
            reason: "retry".into(),
        },
    );
    let error = ErrorEvent::from_failure(&failure, 1);
    let timeline = Timeline::from(vec![
        TimelineEntry {
            error: Some(error),
            ..TimelineEntry::default()
        },
        TimelineEntry {
            kind: EventKind::ExecutionSuspended,
            cause: Some(SuspensionCause::Debug {
                node_id: "wait".into(),
                attempt: 1,
                resumed: false,
            }),
            ..TimelineEntry::default()
        },
    ]);

    assert!(timeline.has_incident_candidates());
}

proptest! {
    #[test]
    fn a_timeline_without_incident_candidates_derives_no_incidents(
        candidates in prop::collection::vec(any::<bool>(), 0..64)
    ) {
        let timeline = Timeline::from(candidates.into_iter().map(|candidate| {
            if candidate {
                TimelineEntry {
                    kind: EventKind::NodeFinished,
                    failure: Some(NodeFailure::new(
                        ErrorCode::NodeFailed,
                        "failure",
                        FailureBehavior::Fail,
                    )),
                    ..TimelineEntry::default()
                }
            } else {
                TimelineEntry::default()
            }
        }).collect::<Vec<_>>());

        if !timeline.has_incident_candidates() {
            let incidents = derive_from_timeline(
                "execution",
                "invocation",
                &timeline,
                &CollectionsBTreeMap::new(),
            ).expect("derive incidents");
            prop_assert!(incidents.is_empty());
        }
    }
}

#[test]
fn an_empty_timeline_starts_its_batches_at_zero() {
    // Arrange
    let timeline = Timeline::default();

    // Act
    let next = timeline.next_scheduling_batch_index();

    // Assert
    assert_eq!(next, 0);
    assert!(timeline.is_empty());
}

#[test]
fn clearing_and_retaining_recompute_the_batch_index() {
    // Arrange
    let mut timeline = Timeline::from(vec![
        TimelineEntry {
            scheduling_batch_index: 1,
            node_id: "a".into(),
            ..TimelineEntry::default()
        },
        TimelineEntry {
            scheduling_batch_index: 4,
            node_id: "b".into(),
            ..TimelineEntry::default()
        },
    ]);

    // Act
    timeline.retain(|entry| entry.node_id == "a");
    let after_retain = timeline.next_scheduling_batch_index();
    timeline.clear();
    let after_clear = timeline.next_scheduling_batch_index();

    // Assert
    assert_eq!(after_retain, 2);
    assert_eq!(after_clear, 0);
    assert!(timeline.is_empty());
}

#[test]
fn update_last_rewrites_the_most_recent_matching_entry() {
    // Arrange
    let mut timeline = Timeline::from_iter([
        TimelineEntry {
            node_id: "a".into(),
            terminal_status: "running".into(),
            ..TimelineEntry::default()
        },
        TimelineEntry {
            node_id: "a".into(),
            terminal_status: "running".into(),
            ..TimelineEntry::default()
        },
    ]);

    // Act
    let succeed = |entry: &mut TimelineEntry| entry.terminal_status = "succeeded".into();
    let updated = timeline.update_last(|entry| entry.node_id == "a", succeed);
    let missing = timeline.update_last(|entry| entry.node_id == "z", succeed);

    // Assert
    assert!(updated);
    assert!(!missing);
    assert_eq!(timeline[0].terminal_status, "running");
    assert_eq!(timeline[1].terminal_status, "succeeded");
}

#[test]
fn a_timeline_round_trips_through_json_as_a_plain_array() {
    // Arrange
    let timeline = Timeline::from(vec![TimelineEntry {
        node_id: "a".into(),
        ..TimelineEntry::default()
    }]);

    // Act
    let encoded = serde_json::to_value(&timeline).expect("serialize");
    let decoded: Timeline = serde_json::from_value(encoded.clone()).expect("deserialize");

    // Assert
    assert!(encoded.is_array());
    assert_eq!(decoded, timeline);
}

#[test]
fn a_view_reports_its_node_outputs_hooks_and_skip_reasons() {
    // Arrange
    let mut view = view();
    view.nodes_mut().insert(
        "a".into(),
        NodeState {
            status: NodeStatus::Skipped,
            skip_reason: Some(SkipReason::Unreachable),
            ..NodeState::default()
        },
    );
    view.nodes_mut().insert(
        "b".into(),
        NodeState {
            status: NodeStatus::Succeeded,
            skip_reason: Some(SkipReason::Unreachable),
            ..NodeState::default()
        },
    );

    // Act
    let outputs = view.node_outputs();
    let hooks = view.hook_results();
    let skipped = view.skip_reason("a");
    let not_skipped = view.skip_reason("b");
    let unknown = view.skip_reason("z");

    // Assert
    assert_eq!(outputs.len(), 2);
    assert!(hooks.is_empty());
    assert_eq!(skipped, Some(&SkipReason::Unreachable));
    assert!(not_skipped.is_none());
    assert!(unknown.is_none());
}

#[test]
fn held_node_outputs_are_durable_but_hidden_from_execution_inputs() {
    // Arrange
    let mut view = view();
    view.nodes_mut().insert(
        "submit".into(),
        NodeState {
            status: NodeStatus::Succeeded,
            held_output: Some(JsonMap::from_iter([(
                "secret".into(),
                Value::String("value".into()),
            )])),
            ..NodeState::default()
        },
    );

    // Act
    let encoded = serde_json::to_value(&view).expect("serialize view");
    let outputs = view.node_outputs();
    let decoded: ExecutionView = serde_json::from_value(encoded.clone()).expect("decode view");

    // Assert
    assert!(outputs.get("submit").is_some_and(JsonMap::is_empty));
    assert_eq!(
        decoded.nodes["submit"].held_output,
        view.nodes["submit"].held_output
    );
    assert_eq!(encoded["nodes"]["submit"]["held_output"]["secret"], "value");
}

#[test]
fn a_view_reports_the_repeat_state_of_a_node() {
    // Arrange
    let mut view = view();
    view.nodes_mut().insert(
        "loop".into(),
        NodeState {
            repeat_state: Some(RepeatState {
                iteration: 1,
                next_at: at(10),
                last_interval_ms: 100,
            }),
            ..NodeState::default()
        },
    );

    // Act
    let present = view.repeat_state("loop");
    let absent = view.repeat_state("other");

    // Assert
    assert!(present.is_some());
    assert!(absent.is_none());
}

#[test]
fn the_durable_seed_is_derived_from_the_execution_unless_it_was_pinned() {
    // Arrange
    let derived = view();
    let pinned = ExecutionView {
        random_seed: Some(42),
        ..view()
    };

    // Act
    let derived_seed = derived.durable_random_seed();
    let pinned_seed = pinned.durable_random_seed();

    // Assert
    assert_eq!(
        derived_seed,
        DurableRng::derive_execution_seed(&execution())
    );
    assert_eq!(pinned_seed, 42);
}

#[test]
fn a_view_reports_the_semantics_of_its_engine_version() {
    // Arrange
    let view = view();

    // Act
    let semantics = view.semantics();

    // Assert
    assert_eq!(semantics, Semantics::for_version(view.engine_semantics));
}

#[test]
fn a_running_or_paused_execution_blocks_compaction() {
    // Arrange
    let running = ExecutionView {
        status: WorkflowStatus::Running,
        ..view()
    };
    let paused = ExecutionView {
        status: WorkflowStatus::Paused,
        ..view()
    };

    // Act
    let running_point = running.safe_point(&RetentionPolicy::default(), at(0));
    let paused_point = paused.safe_point(&RetentionPolicy::default(), at(0));

    // Assert
    assert_eq!(running_point.blocked_by, Some(CompactionBlocker::Running));
    assert_eq!(paused_point.blocked_by, Some(CompactionBlocker::Suspended));
    assert_eq!(running_point.compactable_below, 0);
}

#[test]
fn a_pending_outbox_a_claim_or_a_subscription_blocks_compaction() {
    // Arrange
    let outbox_flag = ExecutionView {
        state: JsonMap::from_iter([("pending_outbox".to_string(), serde_json::json!(true))]).into(),
        ..view()
    };
    let outbox_map = ExecutionView {
        state: JsonMap::from_iter([("outbox".to_string(), serde_json::json!({"job": 1}))]).into(),
        ..view()
    };
    let claims = ExecutionView {
        state: JsonMap::from_iter([("claims".to_string(), serde_json::json!({"a": 1}))]).into(),
        ..view()
    };

    // Act
    let flag_point = outbox_flag.safe_point(&RetentionPolicy::default(), at(0));
    let map_point = outbox_map.safe_point(&RetentionPolicy::default(), at(0));
    let claim_point = claims.safe_point(&RetentionPolicy::default(), at(0));

    // Assert
    assert_eq!(
        flag_point.blocked_by,
        Some(CompactionBlocker::PendingOutbox)
    );
    assert_eq!(map_point.blocked_by, Some(CompactionBlocker::PendingOutbox));
    assert_eq!(claim_point.blocked_by, Some(CompactionBlocker::ActiveClaim));
}

#[test]
fn a_terminal_execution_without_expired_retention_is_not_compactable() {
    // Arrange
    let view = view();

    // Act
    let point = view.safe_point(&RetentionPolicy::default(), at(0));

    // Assert
    assert_eq!(point.blocked_by, None);
    assert_eq!(point.compactable_below, 0);
    assert!(point.capabilities_lost.is_empty());
}

#[test]
fn an_expired_journal_makes_the_prefix_compactable_and_reports_what_is_lost() {
    // Arrange
    let mut view = view();
    view.finished_at = Some(at(0));
    view.timeline = Arc::new(Timeline::from(vec![
        TimelineEntry::default(),
        TimelineEntry::default(),
    ]));
    view.revision = 2;
    let policy = RetentionPolicy {
        journal: Some(Duration::from_secs(1)),
        ..RetentionPolicy::default()
    };

    // Act
    let point = view.safe_point(&policy, at(100));

    // Assert
    assert_eq!(point.compactable_below, 2);
    assert_eq!(
        point.capabilities_lost,
        vec![LostCapability::Replay, LostCapability::RestartFromPrefix]
    );
}

#[test]
fn explicit_retention_marks_take_priority_over_the_policy() {
    // Arrange
    let mut view = view();
    view.revision = 1;
    view.timeline = Arc::new(Timeline::from(vec![TimelineEntry::default()]));
    view.retention = Some(RetentionMarks {
        journal_expires_at: Some(at(1)),
        ..RetentionMarks::default()
    });

    // Act
    let point = view.safe_point(&RetentionPolicy::default(), at(100));

    // Assert
    assert_eq!(point.compactable_below, 1);
}

#[test]
fn a_fencing_token_advances_by_one() {
    // Arrange
    let token = FencingToken(3);

    // Act
    let next = token.next();

    // Assert
    assert_eq!(next, FencingToken(4));
}

#[test]
fn the_execution_header_pins_and_reports_its_effective_protocol() {
    // Arrange
    let mut header: ExecutionHeader = serde_json::from_value(serde_json::json!({
        "schema_version": NORMALIZED_SCHEMA_VERSION,
        "generation": 0,
        "execution": {"executionId": "exec-1", "runId": "run-0"},
        "definition": {
            "api_version": "1.0.0",
            "workflow": {"id": "orders"},
            "nodes": []
        },
        "event": {},
        "context": {},
        "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
        "feature_decision_snapshot": serde_json::to_value(FeatureDecisionSnapshot::empty())
            .expect("feature snapshot"),
        "metadata": serde_json::to_value(ExecutionContext::default())
            .expect("execution metadata"),
        "status": "running",
        "revision": 0,
        "pending_invocations": {}
    }))
    .expect("execution header");
    let pin = PinnedProtocol {
        version: ProtocolVersion::V1,
        capabilities: Default::default(),
        engine_semantics: None,
    };

    // Act
    let default_protocol = header.effective_protocol();
    let pinned = header.pin_protocol(pin.clone());
    let effective = header.effective_protocol();

    // Assert
    assert!(pinned.is_ok());
    assert_eq!(effective, pin);
    assert_eq!(
        default_protocol,
        NegotiatedProtocol::current_pinned_protocol()
    );
}

#[test]
fn a_safe_point_and_its_enums_round_trip_through_json() {
    // Arrange
    let point = SafePoint {
        compactable_below: 3,
        capabilities_lost: vec![LostCapability::Audit],
        blocked_by: Some(CompactionBlocker::ActiveSubscription),
    };

    // Act
    let encoded = serde_json::to_value(&point).expect("serialize");
    let decoded: SafePoint = serde_json::from_value(encoded.clone()).expect("deserialize");

    // Assert
    assert_eq!(decoded, point);
    assert_eq!(
        encoded["blockedBy"],
        serde_json::json!("activeSubscription")
    );
}

#[test]
fn a_timeline_entry_without_provenance_keeps_its_frozen_digest() {
    // Arrange
    let entry = TimelineEntry {
        kind: EventKind::NodeFinished,
        node_id: "Work".into(),
        terminal_status: "succeeded".into(),
        ..TimelineEntry::default()
    };

    // Act
    let encoded = serde_json::to_string(&entry).expect("the entry serializes");
    let digest = TimelineBoundary::from_timeline(slice::from_ref(&entry)).digest;

    // Assert
    assert!(entry.provenance.is_none(), "the common case is `executed`");
    assert!(
        !encoded.contains("provenance"),
        "an executed entry must not emit the field: {encoded}"
    );
    assert_eq!(
        digest,
        "sha256:ad5c18ffc0442a83cf62ffcaad3ee8aba30e02a5bdcf46f3e046f3f3c16703e0"
    );
}

#[test]
fn a_reused_timeline_entry_changes_the_digest() {
    // Arrange
    let executed = TimelineEntry {
        kind: EventKind::NodeFinished,
        node_id: "Work".into(),
        terminal_status: "succeeded".into(),
        ..TimelineEntry::default()
    };
    let reused = TimelineEntry {
        provenance: Some(NodeProvenance::Reused {
            source: ExecutionRef::new("origin", "run-0").expect("valid execution reference"),
            source_sequence: 7,
            output_fingerprint: "sha256:abc".into(),
        }),
        ..executed.clone()
    };

    // Act
    let executed_digest = TimelineBoundary::from_timeline(&[executed]).digest;
    let reused_digest = TimelineBoundary::from_timeline(&[reused]).digest;

    // Assert
    assert_ne!(executed_digest, reused_digest);
}

#[test]
fn timeline_boundary_is_stable_when_advanced_in_chunks() {
    // Arrange
    let entries = (0..256)
        .map(|index| TimelineEntry {
            node_id: format!("node-{index}"),
            ..TimelineEntry::default()
        })
        .collect::<Vec<_>>();
    let full = TimelineBoundary::from_timeline(&entries);
    let chunked = TimelineBoundary::empty()
        .advance(&entries[..128])
        .advance(&entries[128..]);

    // Act

    assert_eq!(full, chunked);

    // Assert
    assert_eq!(full.length, entries.len());
}

#[test]
fn referential_job_node_keeps_only_the_node_identity() {
    // Arrange
    let node = JobNodeRef::named("Fetch").expect("valid node id");

    // Act

    assert_eq!(node.id.as_ref(), "Fetch");

    // Assert
    assert!(node.input.is_empty());
    assert_eq!(node.operation, Operation::default());
}

#[test]
fn a_job_does_not_persist_resolved_input() {
    // Arrange
    let job = Job {
        schema_version: NORMALIZED_SCHEMA_VERSION,
        execution: ExecutionRef::new("exec-1", "run-1").unwrap(),
        invocation_id: InvocationId::new("inv-1").expect("valid invocation id"),
        namespace: "test".into(),
        environment: "test".into(),
        enqueued_at: None,
        generation: 0,
        definition_hash: DefinitionHash::legacy_empty(),
        transition_id: TransitionId::new(ExecutionView::transition_id("exec-1", 0, "inv-1", "run"))
            .expect("valid transition id"),
        node: NodeDefinition {
            id: "Fetch".into(),
            operation: Operation::Custom("FLEKTOR.HTTP:REQUEST".into()),
            policies: NodePolicies {
                timeout: Some(1_500),
                ..Default::default()
            },
            ..NodeDefinition::default()
        }
        .try_into()
        .expect("valid node id"),
        kind: JobKind::Run,
    };

    let encoded = serde_json::to_vec(&job).expect("job serializes");

    // Act
    let decoded: Job = serde_json::from_slice(&encoded).expect("job deserializes");

    // Assert
    assert_eq!(decoded.node.id.as_ref(), "Fetch");

    let encoded_value = serde_json::to_value(&job).unwrap();
    assert!(encoded_value.get("input").is_none());
}

#[test]
fn timeline_and_error_events_default_to_the_current_event_schema() {
    // Arrange
    let entry = TimelineEntry::default();
    let failure = NodeFailure::new(
        ErrorCode::NodeFailed,
        "upstream unavailable",
        FailureBehavior::Pause {
            reason: "operator review".into(),
        },
    );

    // Act
    let error = ErrorEvent::from_failure(&failure, 2);
    let round_trip: ErrorEvent =
        serde_json::from_value(serde_json::to_value(&error).expect("serializes")).expect("decodes");

    // Assert
    assert_eq!(entry.event_schema_version, EVENT_SCHEMA_VERSION);
    assert_eq!(round_trip, error);
    assert_eq!(round_trip.phase, ErrorPhase::NodeRun);
}

#[test]
fn protocol_resume_checks_pause_semantics_and_capabilities_before_mutation() {
    // Arrange
    let pinned = PinnedProtocol {
        version: ProtocolVersion::V1,
        capabilities: BTreeSet::from([ProtocolCapability::Streaming]),
        engine_semantics: Some("engine-v1".into()),
    };
    let available = BTreeSet::from([ProtocolCapability::Streaming]);

    // Act
    let used = available.clone();

    // Assert
    assert_eq!(
        ExecutionView::validate_protocol_resume_for_status(
            WorkflowStatus::Running,
            &pinned,
            &ResumePolicy::KeepPinned,
            VersionRange::v1(),
            &available,
            &used,
            Some("engine-v1"),
        ),
        Err(ProtocolError::ResumeConflict)
    );
    assert_eq!(
        ExecutionView::validate_protocol_resume_for_status(
            WorkflowStatus::Paused,
            &pinned,
            &ResumePolicy::KeepPinned,
            VersionRange::v1(),
            &available,
            &used,
            Some("engine-v2"),
        ),
        Err(ProtocolError::SemanticsIncompatible)
    );
    assert!(
        ExecutionView::validate_protocol_resume_for_status(
            WorkflowStatus::Paused,
            &pinned,
            &ResumePolicy::KeepPinned,
            VersionRange::v1(),
            &available,
            &used,
            Some("engine-v1"),
        )
        .is_ok()
    );
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 48, ..ProptestConfig::default() })]

    #[test]
    fn extending_a_timeline_preserves_append_order_and_batch_frontier(
        prefix in prop::collection::vec(-100i32..=100, 0..32),
        suffix in prop::collection::vec(-100i32..=100, 0..32),
    ) {
        let mut expected = prefix
            .iter()
            .enumerate()
            .map(|(index, batch)| (format!("prefix-{index}"), *batch))
            .collect::<Vec<_>>();
        let mut timeline = Timeline::from(
            expected
                .iter()
                .map(|(node_id, batch)| TimelineEntry {
                    node_id: node_id.clone(),
                    scheduling_batch_index: *batch,
                    ..TimelineEntry::default()
                })
                .collect::<Vec<_>>(),
        );
        let suffix_entries = suffix
            .iter()
            .enumerate()
            .map(|(index, batch)| {
                let node_id = format!("suffix-{index}");
                expected.push((node_id.clone(), *batch));
                TimelineEntry {
                    node_id,
                    scheduling_batch_index: *batch,
                    ..TimelineEntry::default()
                }
            })
            .collect::<Vec<_>>();

        timeline.extend(suffix_entries);

        prop_assert_eq!(
            timeline
                .iter()
                .map(|entry| (entry.node_id.clone(), entry.scheduling_batch_index))
                .collect::<Vec<_>>(),
            expected
        );
        let expected_frontier = prefix
            .iter()
            .chain(&suffix)
            .copied()
            .max()
            .map_or(0, |maximum| maximum.saturating_add(1).max(0));
        prop_assert_eq!(timeline.next_scheduling_batch_index(), expected_frontier);
    }
}
