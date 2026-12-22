//! Persistable effects and transition deltas emitted by execution.

use crate::domain::context::ExecutionRef;
use crate::domain::error::CoreError;
use crate::domain::state::{
    ExecutionView, FencingToken, Job, StateMutation, StateOperation, TimelineEntry,
};
use crate::domain::utils::{Component, JsonMap};
use crate::domain::workflow::{
    DocumentHash, MigrationEvent, MigrationReceipt, NodeStatus, WorkflowDocument,
};
use crate::durable_signals::UpdateCompletion;
use crate::ports::execution::events::{EventEnvelope, OutboxMessage, ReleaseFlowControl};
use crate::ports::execution::models::{ControlReceiptClaim, ExecutionDelta};
use crate::ports::execution::transition::TransitionProjection;
use crate::telemetry::metrics::Metrics;
use serde::{Deserialize, Serialize};
use std::mem::take as MemTake;
use std::sync::Arc;
use std::time::Instant;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Effects {
    pub jobs: Vec<Job>,
    pub events: Vec<EventEnvelope>,
    pub outbox: Vec<OutboxMessage>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub flow_control_releases: Vec<ReleaseFlowControl>,
}

impl Effects {
    pub fn with_jobs(jobs: Vec<Job>) -> Self {
        Self {
            jobs,
            ..Self::default()
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ControlReceiptCommit {
    pub claim: ControlReceiptClaim,
    pub receipt_template: Vec<u8>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
/// Result record committed atomically with an update's execution transition.
#[serde(rename_all = "camelCase")]
pub struct MessageUpdateCompletionCommit {
    /// Idempotency identity of the admitted update.
    pub update_id: String,
    /// Handler output and optional state replacements.
    pub completion: UpdateCompletion,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StateMigrationCommit {
    pub receipt: MigrationReceipt,
    pub target_definition: Arc<WorkflowDocument>,
}

impl StateMigrationCommit {
    pub fn validate(&self, delta: &TransitionDelta) -> Result<(), CoreError> {
        self.receipt
            .validate()
            .map_err(|_| CoreError::InvalidCommand {
                reason: "migration receipt is invalid".into(),
            })?;
        let control_receipt =
            delta
                .control_receipt
                .as_ref()
                .ok_or_else(|| CoreError::InvalidCommand {
                    reason: "migration receipt claim is missing".into(),
                })?;
        let target_pin = delta.projection.pins.definition.as_ref();
        let target_definition_hash = DocumentHash::definition_hash(&self.target_definition)
            .map_err(|_| CoreError::InvalidCommand {
                reason: "migration target definition is invalid".into(),
            })?;
        if delta.execution != self.receipt.execution
            || delta.revision != self.receipt.applied_revision
            || control_receipt.claim.identity.scope != self.receipt.scope
            || control_receipt.claim.identity.execution != self.receipt.execution
            || control_receipt.claim.identity.command_id != self.receipt.command_id
            || control_receipt.claim.fingerprint.is_empty()
            || self.target_definition.workflow.id != self.receipt.target_ref.workflow_id
            || delta.projection.definition_hash.as_ref() != target_definition_hash
            || target_pin.is_none_or(|pin| {
                pin.definition_id != self.receipt.target_ref.workflow_id
                    || pin.version.to_string() != self.receipt.target_ref.version
                    || pin.digest.to_string() != self.receipt.target_ref.digest
            })
        {
            return Err(CoreError::InvalidCommand {
                reason: "migration commit does not match its execution, receipt, or target".into(),
            });
        }
        Ok(())
    }

    pub fn event(&self) -> MigrationEvent {
        MigrationEvent {
            migration_id: self.receipt.migration_id.clone(),
            source_ref: self.receipt.source_ref.clone(),
            target_ref: self.receipt.target_ref.clone(),
            plan_digest: self.receipt.plan_digest.clone(),
        }
    }
}

/// Resource-lock fence that must still be current when this transition commits.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResourceLockFence {
    pub lock_key: String,
    pub fencing_token: FencingToken,
}

impl ResourceLockFence {
    pub fn validate(&self) -> Result<(), CoreError> {
        Component::validate(&self.lock_key, "lock key")?;
        if self.fencing_token.0 == 0 {
            return Err(CoreError::InvalidFencing);
        }
        Ok(())
    }
}

impl ControlReceiptCommit {
    pub fn validate(&self, execution: &ExecutionRef) -> Result<(), CoreError> {
        self.claim.validate()?;
        if &self.claim.identity.execution != execution || self.receipt_template.is_empty() {
            return Err(CoreError::InvalidCommand {
                reason: "control receipt commit does not match its execution or has no template"
                    .into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TransitionDelta {
    pub expected_revision: i64,
    pub revision: i64,
    pub status_changes: Vec<(String, NodeStatus)>,
    pub outputs: Vec<(String, Arc<JsonMap>)>,
    pub timeline_append: Vec<TimelineEntry>,
    pub state_ops: Vec<StateOperation>,
    pub execution: ExecutionRef,
    pub transition_id: String,
    pub invocation_id: Option<String>,
    /// Owner identity for the node claim that fences this transition.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claim_owner_id: Option<String>,
    pub fencing_token: Option<FencingToken>,
    pub engine_instance_id: Option<String>,
    pub engine_epoch: Option<u64>,
    /// Lock fences checked atomically with the transition commit.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub lock_fences: Vec<ResourceLockFence>,
    pub projection: TransitionProjection,
    pub state_mutation: Option<StateMutation>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub control_receipt: Option<ControlReceiptCommit>,
    /// Update result committed with this transition, when the transition completes an update.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_update: Option<MessageUpdateCompletionCommit>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_migration: Option<StateMigrationCommit>,
}

impl TransitionDelta {
    pub fn from_transition(
        before: &ExecutionView,
        after: &ExecutionView,
        transition_id: impl Into<String>,
        execution: ExecutionRef,
        invocation_id: Option<String>,
        fencing_token: Option<FencingToken>,
        state_mutation: Option<StateMutation>,
    ) -> Result<Self, CoreError> {
        if before.execution != after.execution
            || before.execution != execution
            || after.revision != before.revision.saturating_add(1)
            || after.timeline.len() < before.timeline.len()
        {
            return Err(CoreError::ExecutionConflict);
        }
        if before.feature_decision_catalog_digest != after.feature_decision_catalog_digest
            || before.feature_decision_snapshot != after.feature_decision_snapshot
            || after.metadata.feature_decision_catalog_digest
                != after.feature_decision_catalog_digest
            || after.metadata.feature_decision_snapshot.as_ref() != &after.feature_decision_snapshot
        {
            return Err(CoreError::FeatureDecisionConflict);
        }

        let status_changes = after
            .nodes
            .iter()
            .filter_map(|(name, node)| {
                (before.nodes.get(name).map(|old| old.status) != Some(node.status))
                    .then_some((name.clone(), node.status))
            })
            .collect();
        let outputs = after
            .nodes
            .iter()
            .filter_map(|(name, node)| {
                (before.nodes.get(name).map(|old| &old.output) != Some(&node.output))
                    .then_some((name.clone(), node.output.clone()))
            })
            .collect();
        let state_ops = state_mutation
            .as_ref()
            .map(|mutation| mutation.operations.clone())
            .unwrap_or_default();
        let timeline_append = after.timeline[before.timeline.len()..].to_vec();
        let timeline_boundary =
            ExecutionDelta::timeline_boundary_for(before).advance(&timeline_append);
        if after.timeline_boundary.as_ref().is_some_and(|boundary| {
            boundary.length == after.timeline.len() && boundary != &timeline_boundary
        }) {
            return Err(CoreError::ExecutionConflict);
        }
        let now = after
            .metadata
            .now
            .ok_or_else(|| CoreError::MissingTransitionTimestamp {
                node: "execution".into(),
                field: "now".into(),
            })?;

        Ok(Self {
            expected_revision: before.revision,
            revision: after.revision,
            status_changes,
            outputs,
            timeline_append,
            state_ops,
            execution,
            transition_id: transition_id.into(),
            invocation_id,
            claim_owner_id: None,
            fencing_token,
            engine_instance_id: None,
            engine_epoch: None,
            lock_fences: Vec::new(),
            projection: TransitionProjection::from_transition(
                before,
                after,
                timeline_boundary,
                now,
            ),
            state_mutation,
            control_receipt: None,
            message_update: None,
            state_migration: None,
        })
    }

    pub fn materialize(&self, before: &ExecutionView) -> Result<ExecutionView, CoreError> {
        self.materialize_owned(before.clone())
    }

    #[doc(hidden)]
    pub fn materialize_owned(&self, before: ExecutionView) -> Result<ExecutionView, CoreError> {
        self.materialize_owned_recoverable(before)
            .map_err(|(_, error)| error)
    }

    /// Applies a delta while preserving the input view when validation fails.
    #[doc(hidden)]
    #[expect(
        clippy::result_large_err,
        reason = "Return the original execution view with the validation error without boxing or allocating."
    )]
    pub fn materialize_owned_recoverable(
        &self,
        before: ExecutionView,
    ) -> Result<ExecutionView, (ExecutionView, CoreError)> {
        if let Err(error) = self.validate_materialization(&before) {
            return Err((before, error));
        }
        let expected_timeline_len = before.timeline.len() + self.timeline_append.len();
        let expected_boundary =
            ExecutionDelta::timeline_boundary_for(&before).advance(&self.timeline_append);
        let mut view = before;
        self.projection.apply_to(&mut view);
        view.revision = self.revision;
        Arc::make_mut(&mut view.timeline).extend(self.timeline_append.clone());
        view.timeline_boundary = Some(
            self.projection
                .timeline_boundary
                .clone()
                .unwrap_or(expected_boundary),
        );
        debug_assert_eq!(view.timeline.len(), expected_timeline_len);
        Ok(view)
    }

    /// Applies a previously validated delta by moving its timeline additions into the view.
    #[doc(hidden)]
    #[expect(
        clippy::result_large_err,
        reason = "Return the original execution view with the validation error without boxing or allocating."
    )]
    pub fn materialize_owned_recoverable_move(
        &mut self,
        before: ExecutionView,
    ) -> Result<ExecutionView, (ExecutionView, CoreError)> {
        if let Err(error) = self.validate_materialization(&before) {
            return Err((before, error));
        }
        let Some(expected_timeline_len) = before
            .timeline
            .len()
            .checked_add(self.timeline_append.len())
        else {
            return Err((before, CoreError::ExecutionConflict));
        };
        let expected_boundary =
            ExecutionDelta::timeline_boundary_for(&before).advance(&self.timeline_append);
        let timeline_append = MemTake(&mut self.timeline_append);
        let mut view = before;
        self.projection.apply_to(&mut view);
        view.revision = self.revision;
        Arc::make_mut(&mut view.timeline).extend(timeline_append);
        view.timeline_boundary = Some(
            self.projection
                .timeline_boundary
                .take()
                .unwrap_or(expected_boundary),
        );
        debug_assert_eq!(view.timeline.len(), expected_timeline_len);
        Ok(view)
    }

    /// Validates a delta while the current view is still borrowed by its store.
    #[doc(hidden)]
    pub fn validate_materialization(&self, before: &ExecutionView) -> Result<(), CoreError> {
        if before.execution != self.execution
            || before.revision != self.expected_revision
            || self.revision != self.expected_revision.saturating_add(1)
        {
            return Err(CoreError::ExecutionConflict);
        }
        if self.projection.feature_decision_catalog_digest != before.feature_decision_catalog_digest
            || self.projection.feature_decision_snapshot != before.feature_decision_snapshot
            || self.projection.metadata.feature_decision_catalog_digest
                != before.feature_decision_catalog_digest
            || self.projection.metadata.feature_decision_snapshot.as_ref()
                != &before.feature_decision_snapshot
        {
            return Err(CoreError::FeatureDecisionConflict);
        }
        for (owner, patch) in &self.projection.workflow_extension_changes {
            if owner.trim().is_empty() {
                return Err(CoreError::InvalidCommand {
                    reason: "workflow journal patch requires an owner".into(),
                });
            }
            let journal = before
                .workflow_extension_state
                .get(owner)
                .cloned()
                .unwrap_or_default();
            journal
                .validate_patch(patch)
                .map_err(|message| CoreError::InvalidCommand {
                    reason: message.into(),
                })?;
        }
        before
            .timeline
            .len()
            .checked_add(self.timeline_append.len())
            .ok_or(CoreError::ExecutionConflict)?;
        let expected_boundary =
            ExecutionDelta::timeline_boundary_for(before).advance(&self.timeline_append);
        if self
            .projection
            .timeline_boundary
            .as_ref()
            .is_some_and(|boundary| boundary != &expected_boundary)
        {
            return Err(CoreError::ExecutionConflict);
        }
        Ok(())
    }

    pub fn encoded_size(&self) -> Result<usize, CoreError> {
        let payload = serde_json::json!({
            "expectedRevision": self.expected_revision,
            "revision": self.revision,
            "statusChanges": &self.status_changes,
            "outputs": &self.outputs,
            "timelineAppend": &self.timeline_append,
            "stateOps": &self.state_ops,
            "execution": &self.execution,
            "transitionId": &self.transition_id,
            "invocationId": &self.invocation_id,
            "fencingToken": &self.fencing_token,
            "engineInstanceId": &self.engine_instance_id,
            "engineEpoch": &self.engine_epoch,
            "lockFences": &self.lock_fences,
            "stateMutation": &self.state_mutation,
        });

        let started = Instant::now();
        let encoded = serde_json::to_vec(&payload)
            .map(|encoded| encoded.len())
            .map_err(|_error| CoreError::Store {
                reason: format!("serialize transition delta: {error}", error = "<redacted>"),
            })?;
        Metrics::serialization_observed(started.elapsed(), encoded);
        Ok(encoded)
    }
}

#[derive(Clone, Debug)]
pub struct TransitionCommit {
    pub view: ExecutionView,
    pub committed: bool,
}

/// Largest number of transitions one chain commit accepts.
pub const MAX_DELTA_CHAIN: usize = 64;

/// One transition of an atomic chain: its delta and the effects committed with it.
#[derive(Debug)]
pub struct ChainedTransition {
    pub delta: TransitionDelta,
    pub effects: Effects,
}

impl ChainedTransition {
    /// Checks that `chain` is a non-empty, bounded run of consecutive revisions of one execution.
    ///
    /// # Errors
    ///
    /// Returns [`CoreError::InvalidCommand`] when the chain is empty, longer than
    /// [`MAX_DELTA_CHAIN`], spans more than one execution, or a delta does not start at the revision
    /// its predecessor produced.
    pub fn validate_chain(chain: &[Self]) -> Result<(), CoreError> {
        let Some(first) = chain.first() else {
            return Err(CoreError::InvalidCommand {
                reason: "a delta chain needs at least one transition".into(),
            });
        };
        if chain.len() > MAX_DELTA_CHAIN {
            return Err(CoreError::InvalidCommand {
                reason: "a delta chain exceeds the transition limit".into(),
            });
        }
        let mut expected = first.delta.expected_revision;
        for step in chain {
            if step.delta.execution != first.delta.execution
                || step.delta.expected_revision != expected
            {
                return Err(CoreError::InvalidCommand {
                    reason: "a delta chain must be consecutive revisions of one execution".into(),
                });
            }
            expected = step.delta.revision;
        }
        Ok(())
    }
}
