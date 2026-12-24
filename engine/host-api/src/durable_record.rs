use crate::domain::context::{Baggage, DurableRng, ExecutionRef, InvocationTarget, Principal};
use crate::domain::error::CoreError;
use crate::domain::runtime::RequestFingerprint;
use crate::domain::state::{
    ExecutionView, FeatureDecisionCatalogDigest, FeatureDecisionSnapshot, SemanticDecisionCatalog,
};
use crate::domain::utils::Version;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{self, Value};
use std::collections::{BTreeMap, BTreeSet};

use crate::durable_migration::{
    DurableMigrationPlan, DurableMigrationPreview, DurableMigrationRegistry,
};
use crate::durable_signals::{
    SignalConflict, SignalEnvelope, SignalReceipt, SignalRequest, UpdateRecord,
};
use crate::durable_types::{
    DURABLE_CONTROL_SCHEMA_VERSION, DurableCheckpoint, DurableControlEvent, DurableControlMessage,
    DurableJson, ParentClosePolicy,
};
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DurableExecution {
    pub schema_version: u16,
    pub execution: ExecutionRef,
    #[serde(default)]
    pub target: InvocationTarget,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub random_seed: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_fingerprint: Option<RequestFingerprint>,
    pub feature_decision_catalog_digest: FeatureDecisionCatalogDigest,
    pub feature_decision_snapshot: FeatureDecisionSnapshot,
    pub workflow_id: String,
    pub version: String,
    pub status: String,
    pub revision: u64,
    #[serde(default)]
    pub event: Value,
    #[serde(default)]
    pub context: Value,
    #[serde(default)]
    pub variables: Value,
    #[serde(default)]
    pub metadata: Value,
    #[serde(default)]
    pub principal: Principal,
    #[serde(default)]
    pub baggage: Baggage,
    #[serde(default)]
    pub parent: Option<ExecutionRef>,
    #[serde(default)]
    pub lineage: Vec<ExecutionRef>,
    #[serde(default)]
    pub children: BTreeMap<String, ChildLink>,
    #[serde(default)]
    pub signals: Vec<SignalEnvelope>,
    #[serde(default)]
    pub updates: BTreeMap<String, UpdateRecord>,
    #[serde(default)]
    pub checkpoints: BTreeMap<String, DurableCheckpoint>,
    #[serde(default)]
    pub continued_to: Option<ExecutionRef>,
    #[serde(default)]
    pub schedules: BTreeSet<String>,
    #[serde(default)]
    pub control_events: Vec<DurableControlEvent>,
    #[serde(default)]
    pub control_outbox: Vec<DurableControlMessage>,
}

pub struct DurableExecutionInput {
    pub execution: ExecutionRef,
    pub workflow_id: String,
    pub version: String,
    pub event: Value,
    pub context: Value,
    pub variables: Value,
    pub metadata: Value,
    pub feature_decision_catalog_digest: FeatureDecisionCatalogDigest,
    pub feature_decision_snapshot: FeatureDecisionSnapshot,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChildLink {
    pub execution: ExecutionRef,
    pub workflow_id: String,
    pub version: String,
    pub close_policy: ParentClosePolicy,
    pub status: String,
}

impl DurableExecution {
    pub fn message_snapshot(view: &ExecutionView) -> Result<Self, CoreError> {
        let mut snapshot = Self::new_with_feature_decisions(DurableExecutionInput {
            execution: view.execution.clone(),
            workflow_id: view.metadata.workflow_id.clone(),
            version: view.metadata.version.clone(),
            event: Value::Object(view.event.as_ref().clone()),
            context: Value::Object(view.context.as_ref().clone()),
            variables: Value::Object((*view.variables).clone()),
            metadata: Value::Object(view.metadata.metadata.clone()),
            feature_decision_catalog_digest: view.feature_decision_catalog_digest.clone(),
            feature_decision_snapshot: view.feature_decision_snapshot.clone(),
        })?;
        snapshot.target = view.target.clone();
        snapshot.random_seed = view.random_seed;
        snapshot.status = view.status.to_string();
        snapshot.revision =
            u64::try_from(view.revision).map_err(|_| CoreError::InvalidCommand {
                reason: "execution revision is negative".into(),
            })?;
        snapshot.principal = view.metadata.principal.clone();
        snapshot.baggage = view.metadata.baggage.clone();
        Ok(snapshot)
    }

    pub fn durable_random_seed(&self) -> u64 {
        self.random_seed
            .unwrap_or_else(|| DurableRng::derive_execution_seed(&self.execution))
    }

    pub fn new(
        execution: ExecutionRef,
        workflow_id: impl Into<String>,
        version: impl Into<String>,
        event: Value,
        context: Value,
        variables: Value,
        metadata: Value,
    ) -> Result<Self, CoreError> {
        Self::new_with_feature_decisions(DurableExecutionInput {
            execution,
            workflow_id: workflow_id.into(),
            version: version.into(),
            event,
            context,
            variables,
            metadata,
            feature_decision_catalog_digest: FeatureDecisionCatalogDigest::current(),
            feature_decision_snapshot: FeatureDecisionSnapshot::empty(),
        })
    }

    pub fn new_with_feature_decisions(input: DurableExecutionInput) -> Result<Self, CoreError> {
        input.execution.validate()?;
        SemanticDecisionCatalog::empty().validate_negotiated(
            &input.feature_decision_catalog_digest,
            &input.feature_decision_snapshot,
        )?;
        let target_version =
            Version::parse(&input.version).map_err(|error| CoreError::InvalidCommand {
                reason: error.to_string(),
            })?;
        Ok(Self {
            schema_version: DURABLE_CONTROL_SCHEMA_VERSION,
            random_seed: Some(DurableRng::derive_execution_seed(&input.execution)),
            request_fingerprint: None,
            execution: input.execution.clone(),
            feature_decision_catalog_digest: input.feature_decision_catalog_digest,
            feature_decision_snapshot: input.feature_decision_snapshot,
            target: InvocationTarget::WorkflowRun {
                workflow_id: input.workflow_id.clone(),
                version: target_version,
                scope: None,
            },
            workflow_id: input.workflow_id,
            version: input.version,
            status: "running".into(),
            revision: 0,
            event: DurableJson::redact_json(&input.event),
            context: DurableJson::redact_json(&input.context),
            variables: DurableJson::redact_json(&input.variables),
            metadata: DurableJson::redact_json(&input.metadata),
            principal: Principal::default(),
            baggage: Baggage::default(),
            parent: None,
            lineage: Vec::new(),
            children: BTreeMap::new(),
            signals: Vec::new(),
            updates: BTreeMap::new(),
            checkpoints: BTreeMap::new(),
            continued_to: None,
            schedules: BTreeSet::new(),
            control_events: Vec::new(),
            control_outbox: Vec::new(),
        })
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "The published API signature takes ownership"
    )]
    pub fn append_control_event(
        &mut self,
        kind: impl Into<String>,
        before_revision: u64,
        occurred_at: DateTime<Utc>,
        payload: Value,
    ) {
        self.control_events.push(DurableControlEvent {
            sequence: self.control_events.len() as u64,
            execution: self.execution.clone(),
            kind: kind.into(),
            before_revision,
            after_revision: self.revision,
            occurred_at,
            payload: DurableJson::redact_json(&payload),
        });
    }

    pub fn checkpoint(&self, invocation_id: &str) -> Option<DurableCheckpoint> {
        self.checkpoints.get(invocation_id).cloned()
    }

    pub fn apply_signal(
        &mut self,
        request: &SignalRequest,
        received_at: chrono::DateTime<Utc>,
        max_inbox: usize,
    ) -> Result<SignalReceipt, CoreError> {
        SignalRequest::validate_signal(request)?;
        let payload = DurableJson::redact_json(&request.payload);
        if let Some(existing) = self
            .signals
            .iter()
            .find(|signal| signal.request_id == request.request_id)
        {
            if existing.name != request.name
                || existing.payload != payload
                || existing.on_conflict != request.on_conflict
                || existing.handler_node != request.handler_node
            {
                return Err(CoreError::MessageIdempotencyConflict);
            }
            return Ok(SignalReceipt {
                request_id: request.request_id.clone(),
                accepted: true,
                duplicate: true,
                sequence: existing.sequence,
                accepted_at: existing.received_at,
                revision: existing.accepted_revision,
                value: Some(existing.payload.clone()),
            });
        }

        if self.terminal() {
            return Err(CoreError::MessageTargetTerminal);
        }

        let current = self
            .signals
            .iter()
            .rposition(|signal| signal.name == request.name);
        if request.on_conflict == SignalConflict::Ignore
            && let Some(index) = current
        {
            let existing = &self.signals[index];
            return Ok(SignalReceipt {
                request_id: request.request_id.clone(),
                accepted: true,
                duplicate: false,
                sequence: existing.sequence,
                accepted_at: existing.received_at,
                revision: existing.accepted_revision,
                value: Some(existing.payload.clone()),
            });
        }
        let replaces = current.is_some() && request.on_conflict == SignalConflict::Overwrite;
        if !replaces && self.signals.len() >= max_inbox {
            return Err(CoreError::InboxFull { max: max_inbox });
        }
        let sequence = self
            .signals
            .iter()
            .map(|signal| signal.sequence)
            .max()
            .unwrap_or_default()
            .saturating_add(1);
        let envelope = SignalEnvelope {
            request_id: request.request_id.clone(),
            name: request.name.clone(),
            handler_node: request.handler_node.clone(),
            payload,
            sequence,
            received_at,
            accepted_revision: self.revision.saturating_add(1),
            on_conflict: request.on_conflict,
        };
        let value = envelope.payload.clone();
        let accepted_at = envelope.received_at;
        let revision = envelope.accepted_revision;
        if let Some(index) = current.filter(|_| replaces) {
            self.signals[index] = envelope;
        } else {
            self.signals.push(envelope);
        }
        Ok(SignalReceipt {
            request_id: request.request_id.clone(),
            accepted: true,
            duplicate: false,
            sequence,
            accepted_at,
            revision,
            value: Some(value),
        })
    }

    pub fn migration_plan(&self) -> Result<DurableMigrationPlan, CoreError> {
        self.migration_plan_with(&DurableMigrationRegistry::default())
    }

    pub fn migration_plan_with(
        &self,
        registry: &DurableMigrationRegistry,
    ) -> Result<DurableMigrationPlan, CoreError> {
        registry.plan(self).map_err(CoreError::from)
    }

    pub fn validate_schema(&self) -> Result<DurableMigrationPreview, CoreError> {
        Ok(self.migration_plan()?.preview().clone())
    }

    pub fn validate(&self) -> Result<(), CoreError> {
        SemanticDecisionCatalog::empty().validate_negotiated(
            &self.feature_decision_catalog_digest,
            &self.feature_decision_snapshot,
        )?;
        self.validate_schema().map(|_| ())
    }

    pub fn terminal(&self) -> bool {
        matches!(
            self.status.as_str(),
            "completed" | "failed" | "cancelled" | "terminated" | "continued"
        )
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::context::{DurableRng, ExecutionRef};
    use crate::domain::state::FencingToken;
    use chrono::DateTime;
    use serde_json::{self, json};

    use crate::durable_record::{
        ChildLink, CoreError, DurableExecution, SignalConflict, SignalRequest, Utc, Value,
    };
    use crate::durable_types::REDACTED_VALUE;
    use crate::durable_types::{
        DURABLE_CONTROL_SCHEMA_VERSION, DurableCheckpoint, ParentClosePolicy,
    };

    fn execution() -> ExecutionRef {
        ExecutionRef::new("exec-1", "run-0").expect("execution")
    }

    fn blank_execution() -> ExecutionRef {
        serde_json::from_value(json!({"executionId": "", "runId": ""}))
            .expect("legacy blank execution reference")
    }

    fn record() -> DurableExecution {
        DurableExecution::new(
            execution(),
            "orders",
            "1.0.0",
            json!({"token": "secret", "id": 7}),
            json!({"tenant": "acme"}),
            json!({"count": 1}),
            json!({"source": "api"}),
        )
        .expect("record")
    }

    fn signal(request_id: &str, payload: Value, on_conflict: SignalConflict) -> SignalRequest {
        SignalRequest {
            execution: execution(),
            request_id: request_id.into(),
            name: "refresh".into(),
            handler_node: None,
            payload,
            on_conflict,
        }
    }

    fn checkpoint(invocation_id: &str) -> DurableCheckpoint {
        DurableCheckpoint {
            invocation_id: invocation_id.into(),
            attempt: 1,
            fencing_token: FencingToken(2),
            recorded_at: DateTime::<Utc>::from_timestamp(0, 0).expect("timestamp"),
            inline: Some(json!({"step": 1})),
            blob: None,
        }
    }

    #[test]
    fn a_new_record_starts_running_at_revision_zero_with_a_derived_seed() {
        // Arrange
        let execution = execution();

        // Act
        let record = record();

        // Assert
        assert_eq!(record.schema_version, DURABLE_CONTROL_SCHEMA_VERSION);
        assert_eq!(record.workflow_id, "orders");
        assert_eq!(record.status, "running");
        assert_eq!(record.revision, 0);
        assert_eq!(
            record.random_seed,
            Some(DurableRng::derive_execution_seed(&execution))
        );
        assert!(record.request_fingerprint.is_none());
        assert!(record.children.is_empty());
        assert!(record.control_events.is_empty());
    }

    #[test]
    fn a_new_record_redacts_every_payload_it_stores() {
        // Arrange
        let secret = json!({"token": "secret", "id": 7});

        // Act
        let record = DurableExecution::new(
            execution(),
            "orders",
            "1.0.0",
            secret.clone(),
            secret.clone(),
            secret.clone(),
            secret,
        )
        .expect("record");

        // Assert
        assert_eq!(record.event["token"], REDACTED_VALUE);
        assert_eq!(record.event["id"], json!(7));
        assert_eq!(record.context["token"], REDACTED_VALUE);
        assert_eq!(record.variables["token"], REDACTED_VALUE);
        assert_eq!(record.metadata["token"], REDACTED_VALUE);
    }

    #[test]
    fn a_record_needs_a_valid_execution_and_a_semver_version() {
        // Arrange
        let blank_execution = blank_execution();

        // Act
        let bad_execution = DurableExecution::new(
            blank_execution,
            "orders",
            "1.0.0",
            json!(null),
            json!(null),
            json!(null),
            json!(null),
        );
        let bad_version = DurableExecution::new(
            execution(),
            "orders",
            "v1",
            json!(null),
            json!(null),
            json!(null),
            json!(null),
        );

        // Assert
        assert!(bad_execution.is_err());
        assert!(bad_version.is_err());
    }

    #[test]
    fn the_random_seed_falls_back_to_the_execution_when_it_is_not_stored() {
        // Arrange
        let mut record = record();
        let stored = record.durable_random_seed();
        record.random_seed = None;

        // Act
        let derived = record.durable_random_seed();

        // Assert
        assert_eq!(stored, derived);
        assert_eq!(derived, DurableRng::derive_execution_seed(&execution()));
    }

    #[test]
    fn every_appended_control_event_is_numbered_and_redacted() {
        // Arrange
        let mut record = record();
        record.revision = 4;
        let occurred_at = DateTime::from_timestamp(1_700_000_000, 0).expect("test timestamp");

        // Act
        record.append_control_event("cancel", 3, occurred_at, json!({"token": "secret"}));
        record.append_control_event("terminate", 4, occurred_at, json!({"reason": "stop"}));

        // Assert
        assert_eq!(record.control_events.len(), 2);
        assert_eq!(record.control_events[0].sequence, 0);
        assert_eq!(record.control_events[1].sequence, 1);
        assert_eq!(record.control_events[0].kind, "cancel");
        assert_eq!(record.control_events[0].before_revision, 3);
        assert_eq!(record.control_events[0].after_revision, 4);
        assert_eq!(record.control_events[0].occurred_at, occurred_at);
        assert_eq!(record.control_events[0].payload["token"], REDACTED_VALUE);
        assert_eq!(record.control_events[1].payload["reason"], json!("stop"));
    }

    #[test]
    fn durable_control_event_time_comes_from_the_injected_clock() {
        // Arrange
        let mut record = record();
        let now = DateTime::from_timestamp(1_700_000_123, 456_000_000).expect("clock time");

        // Act
        record.append_control_event("signal_received", 0, now, json!({"accepted": true}));

        // Assert
        assert_eq!(record.control_events[0].occurred_at, now);
    }

    #[test]
    fn a_checkpoint_is_returned_only_for_an_invocation_that_stored_one() {
        // Arrange
        let mut record = record();
        record
            .checkpoints
            .insert("inv-1".into(), checkpoint("inv-1"));

        // Act
        let found = record.checkpoint("inv-1");
        let missing = record.checkpoint("inv-2");

        // Assert
        assert_eq!(found.map(|entry| entry.attempt), Some(1));
        assert!(missing.is_none());
    }

    #[test]
    fn signal_conflicts_apply_ignore_overwrite_and_enqueue_in_arrival_order() {
        // Arrange
        let mut record = record();
        let first = signal("signal-1", json!({"value": 1}), SignalConflict::Overwrite);
        let ignored = signal("signal-2", json!({"value": 2}), SignalConflict::Ignore);
        let overwritten = signal("signal-3", json!({"value": 3}), SignalConflict::Overwrite);
        let queued_one = signal("signal-4", json!({"value": 4}), SignalConflict::Enqueue);
        let queued_two = signal("signal-5", json!({"value": 5}), SignalConflict::Enqueue);
        let at = DateTime::<Utc>::from_timestamp(10, 0).expect("timestamp");

        // Act
        let accepted = record.apply_signal(&first, at, 8).expect("first signal");
        let ignored_receipt = record
            .apply_signal(&ignored, at, 8)
            .expect("ignored signal");
        let overwritten_receipt = record
            .apply_signal(&overwritten, at, 8)
            .expect("overwritten signal");
        record
            .apply_signal(&queued_one, at, 8)
            .expect("first queued signal");
        record
            .apply_signal(&queued_two, at, 8)
            .expect("second queued signal");

        // Assert
        assert_eq!(accepted.value, Some(json!({"value": 1})));
        assert_eq!(ignored_receipt.value, Some(json!({"value": 1})));
        assert_eq!(overwritten_receipt.value, Some(json!({"value": 3})));
        assert_eq!(
            record
                .signals
                .iter()
                .map(|signal| signal.payload.clone())
                .collect::<Vec<_>>(),
            vec![
                json!({"value": 3}),
                json!({"value": 4}),
                json!({"value": 5})
            ]
        );
        assert_eq!(
            record
                .signals
                .iter()
                .map(|signal| signal.sequence)
                .collect::<Vec<_>>(),
            vec![2, 3, 4]
        );
    }

    #[test]
    fn signal_requests_are_idempotent_and_conflicting_retries_are_rejected() {
        // Arrange
        let mut record = record();
        let request = signal("signal-1", json!({"value": 1}), SignalConflict::Enqueue);
        let conflicting = signal("signal-1", json!({"value": 2}), SignalConflict::Enqueue);
        let at = DateTime::<Utc>::from_timestamp(10, 0).expect("timestamp");

        // Act
        let accepted = record.apply_signal(&request, at, 8).expect("signal");
        let duplicate = record.apply_signal(&request, at, 8).expect("duplicate");
        let conflict = record.apply_signal(&conflicting, at, 8);

        // Assert
        assert!(!accepted.duplicate);
        assert!(duplicate.duplicate);
        assert_eq!(duplicate.sequence, accepted.sequence);
        assert_eq!(duplicate.accepted_at, accepted.accepted_at);
        assert_eq!(duplicate.revision, accepted.revision);
        assert_eq!(accepted.accepted_at, at);
        assert_eq!(accepted.revision, 1);
        assert!(matches!(
            conflict,
            Err(CoreError::MessageIdempotencyConflict)
        ));
        assert_eq!(record.signals.len(), 1);
    }

    #[test]
    fn signal_inbox_limits_only_new_values() {
        // Arrange
        let mut record = record();
        let first = signal("signal-1", json!({"value": 1}), SignalConflict::Enqueue);
        let second = signal("signal-2", json!({"value": 2}), SignalConflict::Enqueue);
        let replacement = signal("signal-3", json!({"value": 3}), SignalConflict::Overwrite);
        let at = DateTime::<Utc>::from_timestamp(10, 0).expect("timestamp");
        record.apply_signal(&first, at, 1).expect("first signal");

        // Act
        let full = record.apply_signal(&second, at, 1);
        let replaced = record.apply_signal(&replacement, at, 1);

        // Assert
        assert!(matches!(full, Err(CoreError::InboxFull { max: 1 })));
        assert_eq!(
            replaced.expect("replacement").value,
            Some(json!({"value": 3}))
        );
        assert_eq!(record.signals.len(), 1);
    }

    #[test]
    fn a_record_from_another_schema_version_is_rejected() {
        // Arrange
        let current = record();
        let future = DurableExecution {
            schema_version: DURABLE_CONTROL_SCHEMA_VERSION + 1,
            ..record()
        };
        let broken_execution = DurableExecution {
            execution: blank_execution(),
            ..record()
        };

        // Act
        let accepted = current.validate();
        let unsupported = future.validate_schema();
        let invalid = broken_execution.validate();

        // Assert
        assert!(accepted.is_ok());
        assert!(matches!(unsupported, Err(CoreError::UnsupportedSchema(_))));
        assert!(invalid.is_err());
    }

    #[test]
    fn only_a_settled_status_is_terminal() {
        // Arrange
        let statuses = [
            "running",
            "suspended",
            "completed",
            "failed",
            "cancelled",
            "terminated",
            "continued",
        ];

        // Act
        let terminal = statuses.map(|status| {
            DurableExecution {
                status: status.into(),
                ..record()
            }
            .terminal()
        });

        // Assert
        assert_eq!(terminal, [false, false, true, true, true, true, true]);
    }

    #[test]
    fn a_child_link_round_trips_through_its_camel_case_wire() {
        // Arrange
        let link = ChildLink {
            execution: execution(),
            workflow_id: "child".into(),
            version: "1.0.0".into(),
            close_policy: ParentClosePolicy::default(),
            status: "running".into(),
        };

        // Act
        let encoded = serde_json::to_value(&link).expect("serializes");
        let decoded: ChildLink = serde_json::from_value(encoded.clone()).expect("decodes");

        // Assert
        assert_eq!(encoded["workflowId"], json!("child"));
        assert_eq!(decoded.status, "running");
    }
}
