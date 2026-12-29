//! Durable execution records, transitions, and idempotent coordination requests.

mod effects;
mod events;
mod models;
mod queue;
mod store;
mod terminal;
mod transition;

pub use effects::*;
pub use events::*;
pub use models::*;
pub use queue::*;
pub use store::{
    ExecutionClaimsAndGatesStore, ExecutionControlReceiptStore, ExecutionDeliveryView,
    ExecutionEventIngressStore, ExecutionFlowControlStore, ExecutionJournalStore,
    ExecutionMessageUpdateStore, ExecutionRetentionStore, ExecutionStore,
    ExecutionWorkflowRegistryStore, RetainedPayloadUsage,
};
pub use terminal::{TerminalWakeId, TerminalWakeup};
pub use transition::*;

#[cfg(test)]
mod tests {
    use crate::domain::context::ProductScope;
    use crate::domain::runtime::Idempotency;
    use crate::domain::state::{
        ExecutionView, FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionCatalogDigest,
        FeatureDecisionSnapshot, Incident, IncidentState, IncidentType, TIMELINE_BOUNDARY_VERSION,
        Timeline, TimelineBoundary, TimelineEntry,
    };
    use crate::domain::workflow::DocumentHash;
    use serde_json::{Value, json};
    use std::sync::Arc;

    use crate::domain::context::{ExecutionRef, NodeContext};
    use crate::domain::deployment::{DeploymentId, RolloutDecision};
    use crate::domain::error::CoreError;
    use crate::domain::utils::JsonMap;
    use crate::domain::workflow::WorkflowStatus;
    use crate::ports::execution::effects::{Effects, TransitionCommit, TransitionDelta};
    use crate::ports::execution::events::{
        EventDeliveryPolicy, EventDeliveryStatus, EventEnvelope, ReleaseFlowControl,
    };
    use crate::ports::execution::models::{
        BatchCommitResult, ExecutionEvent, ExecutionEventPage, InvocationReceipt,
        PersistenceCapabilities, StartRequest, SuccessfulExecutionRef,
    };
    use crate::ports::execution::queue::{EventIngressReceipt, EventIngressRequest};
    use crate::ports::execution::store::ExecutionDeliveryView;
    use crate::ports::execution::transition::NormalizedTransition;
    use crate::ports::{ExecutionJournalStore, ExecutionWorkflowRegistryStore};
    use async_trait::async_trait;
    use chrono::{DateTime, Utc};
    use std::time::Duration;

    fn view() -> ExecutionView {
        serde_json::from_value(json!({
            "schema_version": 1,
            "execution": {
                "executionId": "execution-1",
                "runId": "run-0"
            },
            "definition": {
                "api_version": "1.0.0",
                "workflow": {
                    "id": "delta-oracle",
                    "event_schema": {
                        "type": "object"
                    },
                    "entry": ["step"]
                },
                "nodes": [
                    {
                        "id": "step",
                        "operation": "mapping",
                        "input": {
                            "values": {
                                "ok": true
                            }
                        }
                    }
                ],
            },
            "event": {},
            "context": {},
            "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
            "feature_decision_snapshot": serde_json::to_value(
                FeatureDecisionSnapshot::empty(),
            )
            .expect("feature decision snapshot"),
            "metadata": {
                "now": "2026-01-02T03:04:05Z",
                "featureDecisionCatalogDigest": FEATURE_DECISION_CATALOG_DIGEST,
                "featureDecisionSnapshot": serde_json::to_value(
                    FeatureDecisionSnapshot::empty(),
                )
                .expect("feature decision snapshot")
            },
            "state": {
                "statuses": {},
                "outputs": {}
            },
            "status": "running",
            "revision": 1,
            "pending_invocations": {},
            "timeline": [],
            "nodes": {},
            "workflow": {}
        }))
        .expect("valid delta oracle view")
    }

    fn alternate_feature_snapshot() -> FeatureDecisionSnapshot {
        FeatureDecisionSnapshot::new(
            "sha256:0000000000000000000000000000000000000000000000000000000000000000",
            chrono::DateTime::<chrono::Utc>::UNIX_EPOCH + chrono::Duration::seconds(1),
            Vec::new(),
        )
        .expect("alternate feature snapshot")
    }

    #[test]
    fn default_persistence_capabilities_describe_at_least_once_storage() {
        // Arrange
        let capabilities = PersistenceCapabilities::default();

        // Act
        let missing = capabilities.missing();

        // Assert
        assert!(missing.is_empty());
        assert!(capabilities.atomic_commit);
        assert!(capabilities.idempotent_commit);
        assert!(capabilities.replay);
        assert!(capabilities.leases);
        assert!(capabilities.outbox);
    }

    #[test]
    fn an_event_envelope_derives_a_digest_from_its_scope_and_key() {
        // Arrange
        let payload = JsonMap::from_iter([("id".to_string(), json!(1))]);

        // Act
        let envelope = EventEnvelope::new("order.created", payload.clone());
        let named = envelope.name().to_string();
        let digest = envelope.correlation_digest();
        let scoped = EventEnvelope {
            scope: Some(ProductScope::new("org", "project", "prod").expect("scope")),
            correlation_key: "order-1".into(),
            ..EventEnvelope::new("order.created", payload)
        }
        .correlation_digest();

        // Assert
        assert_eq!(named, "order.created");
        assert!(!digest.is_empty());
        assert_ne!(digest, scoped);
    }

    #[test]
    fn event_ingress_fixture_round_trips_neutral_contracts() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../contracts/1.0.0/fixtures/event-ingress.json"
        ))
        .expect("event ingress fixture");

        let request: EventIngressRequest =
            serde_json::from_value(fixture["request"].clone()).expect("event ingress request");
        let receipt: EventIngressReceipt =
            serde_json::from_value(fixture["receipt"].clone()).expect("event ingress receipt");
        let encoded_request = serde_json::to_value(&request).expect("encoded request");
        let encoded_receipt = serde_json::to_value(&receipt).expect("encoded receipt");

        assert_eq!(encoded_request, fixture["request"]);
        assert_eq!(encoded_receipt, fixture["receipt"]);
    }

    #[test]
    fn every_delivery_status_has_a_stable_wire_name() {
        // Arrange
        let statuses = [
            EventDeliveryStatus::Pending,
            EventDeliveryStatus::Leased,
            EventDeliveryStatus::Delivered,
            EventDeliveryStatus::DeadLettered,
        ];

        // Act
        let names = statuses.map(EventDeliveryStatus::as_str);

        // Assert
        assert_eq!(names, ["pending", "leased", "delivered", "dead_lettered"]);
    }

    #[test]
    fn the_delivery_backoff_doubles_until_it_reaches_its_ceiling() {
        // Arrange
        let policy = EventDeliveryPolicy::default();

        // Act
        let first = policy.backoff(1);
        let second = policy.backoff(2);
        let third = policy.backoff(3);
        let far = policy.backoff(1_000);
        let within = policy.exhausted(policy.max_attempts - 1);
        let reached = policy.exhausted(policy.max_attempts);

        // Assert
        assert_eq!(first, Duration::from_millis(200));
        assert_eq!(second, Duration::from_millis(400));
        assert_eq!(third, Duration::from_millis(800));
        assert_eq!(far, Duration::from_millis(policy.max_delay_ms));
        assert!(!within);
        assert!(reached);
    }

    #[test]
    fn event_buffer_ttl_is_additive_without_changing_default_policy_wire_shape() {
        let default_policy = serde_json::to_value(EventDeliveryPolicy::default()).expect("policy");
        let configured_policy = serde_json::to_value(EventDeliveryPolicy {
            buffer_ttl_ms: 1_000,
            ..EventDeliveryPolicy::default()
        })
        .expect("policy");

        assert!(default_policy.get("bufferTtlMs").is_none());
        assert_eq!(configured_policy["bufferTtlMs"], 1_000);
    }

    #[test]
    fn effects_built_from_jobs_carry_no_events_or_outbox() {
        // Arrange
        let jobs = Vec::new();

        // Act
        let effects = Effects::with_jobs(jobs);

        // Assert
        assert!(effects.jobs.is_empty());
        assert!(effects.events.is_empty());
        assert!(effects.outbox.is_empty());
    }

    #[test]
    fn flow_control_release_effects_round_trip_and_default_from_old_payloads() {
        // Arrange
        let release = ReleaseFlowControl {
            execution: ExecutionRef::new("execution-1", "run-0").expect("execution"),
            transition_id: "transition-1".into(),
        };
        let effects = Effects {
            flow_control_releases: vec![release.clone()],
            ..Effects::default()
        };
        let encoded = serde_json::to_value(&effects).expect("effects");
        let old_payload = json!({"jobs": [], "events": [], "outbox": []});

        // Act
        let decoded: Effects = serde_json::from_value(encoded).expect("decoded effects");
        let old_decoded: Effects = serde_json::from_value(old_payload).expect("old effects");

        // Assert
        assert_eq!(decoded.flow_control_releases, vec![release]);
        assert!(old_decoded.flow_control_releases.is_empty());
    }

    #[test]
    fn flow_control_release_identity_is_stable_and_transition_scoped() {
        // Arrange
        let release = ReleaseFlowControl {
            execution: ExecutionRef::new("execution-1", "run-0").expect("execution"),
            transition_id: "terminal-1".into(),
        };
        let same_release = release.clone();
        let different_transition = ReleaseFlowControl {
            transition_id: "terminal-2".into(),
            ..release.clone()
        };

        // Act
        let release_id = release.release_id();

        // Assert
        assert_eq!(release_id, same_release.release_id());
        assert_ne!(release_id, different_transition.release_id());
        assert_eq!(release_id.len(), 64);
    }

    #[test]
    fn a_start_request_defaults_to_no_idempotency_and_no_restart() {
        // Arrange
        let view = view();

        // Act
        let request = StartRequest::new(view, Vec::new());

        // Assert
        assert!(matches!(request.idempotency, Idempotency::None));
        assert!(request.fingerprint.is_none());
        assert!(request.idempotency_expires_at.is_none());
        assert!(request.restart.is_none());
        assert!(request.jobs.is_empty());
    }

    #[test]
    fn a_delta_carries_the_status_and_output_of_every_changed_node() {
        // Arrange
        let before = view();
        let mut after = before.clone();
        after.revision += 1;
        after.timeline_mut().push(TimelineEntry::default());
        after.incidents.push(Incident {
            incident_id: 7,
            execution_id: "execution-1".into(),
            r#type: IncidentType::Failed,
            node_id: "step".into(),
            activity: "mapping".into(),
            invocation_id: "invocation-1".into(),
            state: IncidentState::Open,
            message: "failed".into(),
            first_transition_id: 2,
            last_transition_id: 2,
            resolved_at: None,
        });
        after.nodes_mut().insert(
            "step".into(),
            serde_json::from_value(json!({
                "name": "step",
                "status": "succeeded",
                "output": {"ok": true},
                "error": "",
                "attempts": 1,
                "started_at": "1970-01-01T00:00:00Z",
                "finished_at": "1970-01-01T00:00:00Z"
            }))
            .expect("node"),
        );
        after.state.insert("added".into(), json!(1));

        // Act
        let delta = TransitionDelta::from_transition(
            &before,
            &after,
            "transition-nodes",
            before.execution.clone(),
            None,
            None,
            None,
        )
        .expect("delta");
        let materialized = delta.materialize(&before).expect("materializes");
        let materialized_owned = delta
            .materialize_owned(before)
            .expect("materializes owned view");

        // Assert
        assert_eq!(materialized.nodes["step"].status.to_string(), "succeeded");
        assert_eq!(materialized.state["added"], json!(1));
        assert_eq!(materialized.incidents, after.incidents);
        assert_eq!(materialized.revision, after.revision);
        assert_eq!(materialized_owned.revision, materialized.revision);
        assert_eq!(materialized_owned.timeline, materialized.timeline);
        assert_eq!(materialized_owned.nodes, materialized.nodes);
        assert_eq!(materialized_owned.state, materialized.state);
        assert_eq!(
            delta.projection.now.to_rfc3339(),
            "2026-01-02T03:04:05+00:00"
        );
        let serialized = serde_json::to_value(&delta).expect("serialized delta");
        assert_eq!(
            serialized["projection"]["now"],
            json!("2026-01-02T03:04:05Z")
        );
        assert_eq!(
            materialized.metadata.now,
            Some(
                chrono::DateTime::parse_from_rfc3339("2026-01-02T03:04:05Z")
                    .expect("timestamp")
                    .with_timezone(&chrono::Utc)
            )
        );
        let mut later = after.clone();
        later.metadata.now = Some(
            chrono::DateTime::parse_from_rfc3339("2026-01-02T03:04:06Z")
                .expect("later timestamp")
                .with_timezone(&chrono::Utc),
        );
        assert_eq!(
            DocumentHash::definition_hash(&after.definition).expect("definition hash"),
            DocumentHash::definition_hash(&later.definition).expect("definition hash")
        );
        assert_eq!(
            DocumentHash::semantic_fingerprint(&after.definition).expect("semantic fingerprint"),
            DocumentHash::semantic_fingerprint(&later.definition).expect("semantic fingerprint")
        );
    }

    #[test]
    fn execution_events_omit_missing_before_and_read_older_before_views() {
        let after = Arc::new(view());
        let event = ExecutionEvent {
            event_schema_version: 1,
            sequence: 0,
            transition_id: "transition-1".into(),
            execution: after.execution.clone(),
            generation: after.generation,
            revision: after.revision,
            kind: "transition".into(),
            at: chrono::DateTime::UNIX_EPOCH,
            before: None,
            after: Arc::clone(&after),
            cause: None,
            error: None,
            migration: None,
        };
        let encoded = serde_json::to_value(&event).expect("encode event without before");
        assert!(encoded.get("before").is_none());
        let decoded: ExecutionEvent =
            serde_json::from_value(encoded.clone()).expect("decode new event");
        assert!(decoded.before.is_none());

        let mut legacy = encoded;
        legacy["before"] = serde_json::to_value(after).expect("encode legacy before view");
        let decoded: ExecutionEvent = serde_json::from_value(legacy).expect("decode legacy event");
        assert!(decoded.before.is_some());
    }

    #[test]
    fn a_transition_cannot_change_the_feature_decision_snapshot() {
        // Arrange
        let before = view();
        let mut after = before.clone();
        after.revision += 1;
        after.timeline_mut().push(TimelineEntry::default());
        after.feature_decision_snapshot = alternate_feature_snapshot();
        after.metadata.feature_decision_snapshot =
            Arc::new(after.feature_decision_snapshot.clone());

        // Act
        let result = TransitionDelta::from_transition(
            &before,
            &after,
            "transition-feature-snapshot-change",
            before.execution.clone(),
            None,
            None,
            None,
        );

        // Assert
        assert!(matches!(result, Err(CoreError::FeatureDecisionConflict)));
    }

    #[test]
    fn a_transition_cannot_change_the_feature_decision_catalog_digest() {
        // Arrange
        let before = view();
        let mut after = before.clone();
        after.revision += 1;
        after.timeline_mut().push(TimelineEntry::default());
        let digest = FeatureDecisionCatalogDigest::parse(
            "sha256:0000000000000000000000000000000000000000000000000000000000000000",
        )
        .expect("well-formed alternate digest");
        after.feature_decision_catalog_digest = digest.clone();
        after.metadata.feature_decision_catalog_digest = digest;

        // Act
        let result = TransitionDelta::from_transition(
            &before,
            &after,
            "transition-feature-catalog-change",
            before.execution.clone(),
            None,
            None,
            None,
        );

        // Assert
        assert!(matches!(result, Err(CoreError::FeatureDecisionConflict)));
    }

    #[test]
    fn a_persisted_transition_cannot_replace_feature_decision_pins() {
        // Arrange
        let before = view();
        let mut after = before.clone();
        after.revision += 1;
        after.timeline_mut().push(TimelineEntry::default());
        let delta = TransitionDelta::from_transition(
            &before,
            &after,
            "transition-feature-pin-corruption",
            before.execution.clone(),
            None,
            None,
            None,
        )
        .expect("valid transition");
        let mut changed_snapshot = delta.clone();
        let snapshot = alternate_feature_snapshot();
        changed_snapshot.projection.feature_decision_snapshot = snapshot.clone();
        changed_snapshot
            .projection
            .metadata
            .feature_decision_snapshot = Arc::new(snapshot);
        let mut changed_catalog = delta;
        let digest = FeatureDecisionCatalogDigest::parse(
            "sha256:0000000000000000000000000000000000000000000000000000000000000000",
        )
        .expect("well-formed alternate digest");
        changed_catalog.projection.feature_decision_catalog_digest = digest.clone();
        changed_catalog
            .projection
            .metadata
            .feature_decision_catalog_digest = digest;

        // Act
        let snapshot_result = changed_snapshot.materialize(&before);
        let catalog_result = changed_catalog.materialize(&before);

        // Assert
        assert!(matches!(
            snapshot_result,
            Err(CoreError::FeatureDecisionConflict)
        ));
        assert!(matches!(
            catalog_result,
            Err(CoreError::FeatureDecisionConflict)
        ));
    }

    #[test]
    fn a_delta_without_a_durable_transition_time_is_rejected() {
        // Arrange
        let before = view();
        let mut after = before.clone();
        after.metadata.now = None;
        after.revision += 1;
        after.timeline_mut().push(TimelineEntry::default());

        // Act
        let result = TransitionDelta::from_transition(
            &before,
            &after,
            "transition-missing-now",
            before.execution.clone(),
            None,
            None,
            None,
        );

        // Assert
        assert!(matches!(
            result,
            Err(CoreError::MissingTransitionTimestamp { node, field })
                if node == "execution" && field == "now"
        ));
    }

    #[test]
    fn a_delta_materializes_an_append_without_scanning_the_history() {
        // Arrange
        let mut before = view();
        before.timeline = Timeline::from(
            (0..10_000)
                .map(|index| TimelineEntry {
                    node_id: format!("step-{index}"),
                    ..TimelineEntry::default()
                })
                .collect::<Vec<_>>(),
        )
        .into();
        before.timeline_boundary = Some(TimelineBoundary::from_timeline(&before.timeline));
        let mut after = before.clone();
        after.revision += 1;
        after.timeline_mut().push(TimelineEntry {
            node_id: "current".into(),
            ..TimelineEntry::default()
        });

        // Act
        let delta = TransitionDelta::from_transition(
            &before,
            &after,
            "transition-1",
            before.execution.clone(),
            None,
            None,
            None,
        )
        .expect("append-only transition");
        let materialized = delta.materialize(&before).expect("materialize delta");
        let replayed = delta.materialize(&materialized);

        // Assert
        assert_eq!(materialized.timeline.len(), 10_001);
        assert_eq!(
            materialized.timeline.last().map(|entry| &entry.node_id),
            Some(&"current".to_string())
        );
        assert_eq!(
            materialized.timeline_boundary,
            Some(TimelineBoundary::from_timeline(&materialized.timeline))
        );
        assert!(matches!(replayed, Err(CoreError::ExecutionConflict)));
    }

    #[test]
    fn the_encoded_delta_size_ignores_the_historical_timeline_prefix() {
        // Arrange
        let mut long_before = view();
        long_before.timeline = Timeline::from(
            (0..10_000)
                .map(|index| TimelineEntry {
                    node_id: format!("history-{index}"),
                    ..TimelineEntry::default()
                })
                .collect::<Vec<_>>(),
        )
        .into();
        long_before.timeline_boundary =
            Some(TimelineBoundary::from_timeline(&long_before.timeline));
        let mut long_after = long_before.clone();
        long_after.revision += 1;
        long_after.timeline_mut().push(TimelineEntry {
            node_id: "current".into(),
            ..TimelineEntry::default()
        });

        let mut short_after = view();
        short_after.revision += 1;
        short_after.timeline_mut().push(TimelineEntry {
            node_id: "current".into(),
            ..TimelineEntry::default()
        });

        // Act
        let long_delta = TransitionDelta::from_transition(
            &long_before,
            &long_after,
            "same-transition",
            long_before.execution.clone(),
            None,
            None,
            None,
        )
        .expect("long delta");
        let short_delta = TransitionDelta::from_transition(
            &view(),
            &short_after,
            "same-transition",
            short_after.execution.clone(),
            None,
            None,
            None,
        )
        .expect("short delta");

        // Assert
        assert_eq!(
            long_delta.encoded_size().expect("long encoded size"),
            short_delta.encoded_size().expect("short encoded size")
        );
    }

    #[test]
    fn a_stale_revision_or_a_shrinking_timeline_is_rejected() {
        // Arrange
        let before = view();
        let mut wrong_revision = before.clone();
        wrong_revision.timeline_mut().push(TimelineEntry::default());
        let mut shrink_before = view();
        shrink_before.timeline_mut().push(TimelineEntry::default());
        let mut shrink_after = shrink_before.clone();
        shrink_after.revision += 1;
        shrink_after.timeline_mut().clear();
        let mut after = before.clone();
        after.revision += 1;
        after.timeline_mut().push(TimelineEntry::default());
        let mut incompatible = before.clone();
        incompatible.revision += 1;

        // Act
        let stale = TransitionDelta::from_transition(
            &before,
            &wrong_revision,
            "transition-1",
            before.execution.clone(),
            None,
            None,
            None,
        );
        let shrunk = TransitionDelta::from_transition(
            &shrink_before,
            &shrink_after,
            "transition-shrink",
            shrink_before.execution.clone(),
            None,
            None,
            None,
        );
        let delta = TransitionDelta::from_transition(
            &before,
            &after,
            "transition-1",
            before.execution.clone(),
            None,
            None,
            None,
        )
        .expect("append-only transition");
        let mismatched = delta.materialize(&incompatible);

        // Assert
        assert!(matches!(stale, Err(CoreError::ExecutionConflict)));
        assert!(matches!(shrunk, Err(CoreError::ExecutionConflict)));
        assert!(matches!(mismatched, Err(CoreError::ExecutionConflict)));
    }

    #[test]
    fn a_delta_with_a_non_adjacent_revision_is_not_materialized() {
        // Arrange
        let before = view();
        let mut after = before.clone();
        after.revision += 1;
        after.timeline_mut().push(TimelineEntry::default());
        let mut delta = TransitionDelta::from_transition(
            &before,
            &after,
            "transition-invalid-revision",
            before.execution.clone(),
            None,
            None,
            None,
        )
        .expect("append-only transition");
        delta.revision += 1;

        // Act
        let result = delta.materialize(&before);

        // Assert
        assert!(matches!(result, Err(CoreError::ExecutionConflict)));
    }

    #[test]
    fn a_corrupt_persisted_boundary_is_rejected() {
        // Arrange
        let before = view();
        let mut after = before.clone();
        after.revision += 1;
        after.timeline_mut().push(TimelineEntry::default());
        after.timeline_boundary = Some(TimelineBoundary {
            version: TIMELINE_BOUNDARY_VERSION,
            length: 1,
            digest: "sha256:corrupt".into(),
        });

        // Act
        let result = TransitionDelta::from_transition(
            &before,
            &after,
            "transition-corrupt-boundary",
            before.execution.clone(),
            None,
            None,
            None,
        );

        // Assert
        assert!(matches!(result, Err(CoreError::ExecutionConflict)));
    }

    fn incident(execution_id: &str) -> Incident {
        Incident {
            incident_id: 7,
            execution_id: execution_id.into(),
            r#type: IncidentType::Failed,
            node_id: "step".into(),
            activity: "mapping".into(),
            invocation_id: "invocation-1".into(),
            state: IncidentState::Open,
            message: "failed".into(),
            first_transition_id: 2,
            last_transition_id: 2,
            resolved_at: None,
        }
    }

    fn pinned_view() -> ExecutionView {
        let mut view = view();
        view.status = WorkflowStatus::Running;
        view.timeline_mut().push(TimelineEntry::default());
        view.incidents.push(incident("execution-1"));
        view.pins.deployment = Some(RolloutDecision {
            deployment: DeploymentId::new(
                ProductScope::new("org", "project", "test").expect("scope"),
                "deployment",
            )
            .expect("deployment"),
            build_id: "build-1".into(),
            policy_revision: 3,
            bucket: 11,
        });
        view
    }

    #[test]
    fn a_delivery_view_carries_the_status_definition_and_deployment_pin() {
        // Arrange
        let view = pinned_view();

        // Act
        let delivery = ExecutionDeliveryView::from_view(&view).expect("delivery view");

        // Assert
        assert_eq!(delivery.status, WorkflowStatus::Running);
        assert!(Arc::ptr_eq(&delivery.definition, &view.definition));
        assert_eq!(delivery.deployment, view.pins.deployment);
    }

    #[test]
    fn a_delivery_view_rejects_an_incident_from_another_execution() {
        // Arrange
        let mut view = view();
        view.incidents.push(incident("execution-2"));

        // Act
        let result = ExecutionDeliveryView::from_view(&view);

        // Assert
        assert!(matches!(result, Err(CoreError::InvalidCommand { .. })));
    }

    struct LoadOnlyJournal(Option<ExecutionView>);

    #[async_trait]
    impl ExecutionJournalStore for LoadOnlyJournal {
        async fn load(
            &self,
            _context: &NodeContext,
            _execution: &ExecutionRef,
        ) -> Result<Option<ExecutionView>, CoreError> {
            Ok(self.0.clone())
        }

        async fn start(
            &self,
            _context: &NodeContext,
            _request: StartRequest,
        ) -> Result<InvocationReceipt, CoreError> {
            Err(CoreError::ExecutionNotFound)
        }

        async fn commit(
            &self,
            _context: &NodeContext,
            _transition: NormalizedTransition<()>,
        ) -> Result<TransitionCommit, CoreError> {
            Err(CoreError::ExecutionNotFound)
        }

        async fn commit_delta(
            &self,
            _context: &NodeContext,
            _delta: TransitionDelta,
            _effects: Effects,
        ) -> Result<TransitionCommit, CoreError> {
            Err(CoreError::ExecutionNotFound)
        }

        async fn last_successful_execution(
            &self,
            _workflow_id: &str,
            _from: DateTime<Utc>,
            _until: DateTime<Utc>,
        ) -> Result<Option<SuccessfulExecutionRef>, CoreError> {
            Ok(None)
        }

        async fn replay_events(
            &self,
            _context: &NodeContext,
            _execution: &ExecutionRef,
        ) -> Result<Vec<ExecutionEvent>, CoreError> {
            Ok(Vec::new())
        }

        async fn replay_events_page(
            &self,
            _context: &NodeContext,
            _execution: &ExecutionRef,
            _after_sequence: Option<u64>,
            _limit: usize,
        ) -> Result<ExecutionEventPage, CoreError> {
            Err(CoreError::ExecutionNotFound)
        }

        async fn commit_batch(
            &self,
            _context: &NodeContext,
            _transitions: Vec<NormalizedTransition<()>>,
        ) -> Vec<BatchCommitResult> {
            Vec::new()
        }
    }

    #[tokio::test]
    async fn the_default_delivery_view_is_derived_from_the_loaded_snapshot() {
        // Arrange
        let view = pinned_view();
        let journal = LoadOnlyJournal(Some(view.clone()));
        let missing = LoadOnlyJournal(None);
        let context = NodeContext::new();

        // Act
        let delivery = journal
            .load_delivery_view(&context, &view.execution)
            .await
            .expect("delivery view")
            .expect("present execution");
        let absent = missing
            .load_delivery_view(&context, &view.execution)
            .await
            .expect("missing delivery view");

        // Assert
        assert_eq!(delivery.status, view.status);
        assert_eq!(delivery.deployment, view.pins.deployment);
        assert!(Arc::ptr_eq(&delivery.definition, &view.definition));
        assert!(absent.is_none());
    }

    struct WorkflowRegistryOnly;

    impl ExecutionWorkflowRegistryStore for WorkflowRegistryOnly {}

    fn consume_workflow_registry(_: &dyn ExecutionWorkflowRegistryStore) {}

    #[test]
    fn consumers_can_depend_on_one_execution_store_role() {
        consume_workflow_registry(&WorkflowRegistryOnly);
    }
}
