//! Remote durable execution-store implementation.

use crate::adapters::remote::wire::{
    commit_result, decode_claim, decode_execution_event_page, decode_execution_events,
    decode_execution_view, from_value, idempotency_string, invoke, invoke_unit, job_wire,
    millis_date, rust_view, serialize_error, transition_wire,
};
use crate::adapters::remote::{CachedWorkflowDefinition, DefinitionRegistry};
use crate::contracts::durable_signals::{MessageUpdateAdmission, UpdateRequest, UpdateResult};
use crate::contracts::port_bridge::PortBridgeTransport;
use crate::contracts::ports::{
    BatchCommitResult, ControlReceiptClaim, ControlReceiptClaimOutcome, ControlReceiptClaimRequest,
    ControlReceiptCommit, ControlReceiptIdentity, ControlReceiptRecord, Effects,
    ExecutionClaimsAndGatesStore, ExecutionControlReceiptStore, ExecutionEvent,
    ExecutionEventIngressStore, ExecutionEventPage, ExecutionFlowControlStore,
    ExecutionJournalStore, ExecutionMessageUpdateStore, ExecutionRetentionStore,
    ExecutionWorkflowRegistryStore, InvocationOutcome, InvocationReceipt,
    MessageUpdateCompletionCommit, NodeClaimRelease, NodeClaimRenewal, NodeClaimRequest,
    NormalizedTransition, OutboxMessage, PendingGateHoldRequest, PendingGateReceipt,
    PendingGateReleaseRequest, PersistenceCapabilities, PurgeReport, PurgeScope, ResourceLockFence,
    StartRequest, SuccessfulExecutionRef, TransitionCommit, TransitionDelta,
};
use crate::domain::context::{ExecutionRef, NodeContext, ProductScope};
use crate::domain::entity::{EntityRegistrationDecision, EntityRegistryRecord};
use crate::domain::error::{CoreError, StructuredError};
use crate::domain::state::{ExecutionView, NodeClaim, PendingGate, RetentionMarks, SafePoint};
use crate::domain::utils::{Component, Version};
use crate::domain::workflow::{
    DocumentHash, RegistrationDecision, TagHistoryEntry, TagUpdate, VersionDisableUpdate,
    VersionSelector, WorkflowDocument, WorkflowProgram, WorkflowRegistryRecord,
    WorkflowTagMutation, WorkflowVersionMutation, WorkflowVersionPage, WorkflowVersionsQuery,
};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};
use std::time::Duration as TimeDuration;

fn definition_mismatch(_key: &(String, String)) -> CoreError {
    let mut error = StructuredError::new(
        "PERSISTED_STATE_CORRUPTED",
        "Stored workflow definition does not match the execution",
    );
    error.retryable = Some(false);
    error.terminal = Some(true);
    error.into_error()
}

fn ensure_definition_hash_matches(
    execution_hash: &str,
    registered_hash: &str,
    key: &(String, String),
) -> Result<(), CoreError> {
    if execution_hash.is_empty() {
        return Ok(());
    }
    // Execution views use raw hex hashes; registry artifacts add the `sha256:` prefix.
    // Accept either execution-view spelling while comparing the same canonical digest.
    let execution_hash = execution_hash
        .strip_prefix("sha256:")
        .unwrap_or(execution_hash);
    if execution_hash != registered_hash {
        return Err(definition_mismatch(key));
    }
    Ok(())
}

pub struct RemoteExecutionStore {
    transport: Arc<dyn PortBridgeTransport>,
    definitions: Arc<RwLock<DefinitionRegistry>>,
}

impl RemoteExecutionStore {
    pub fn new(transport: Arc<dyn PortBridgeTransport>) -> Self {
        Self {
            transport,
            definitions: Arc::new(RwLock::new(BTreeMap::new())),
        }
    }

    pub(super) async fn hydrate_definition(
        &self,
        context: &NodeContext,
        mut view: ExecutionView,
    ) -> Result<ExecutionView, CoreError> {
        let version = if view.metadata.version.is_empty() {
            "1.0.0"
        } else {
            view.metadata.version.as_str()
        };
        let key = (view.metadata.workflow_id.clone(), version.to_string());
        let cached = self
            .definitions
            .read()
            .map_err(|_| CoreError::Store {
                reason: "remote definition registry is poisoned".into(),
            })?
            .get(&key)
            .cloned();
        let cached = match cached {
            Some(cached) => {
                ensure_definition_hash_matches(
                    &view.definition_hash,
                    &cached.definition_hash,
                    &key,
                )?;
                cached
            }
            None => {
                let selector =
                    VersionSelector::Version(Version::parse(version).map_err(|_error| {
                        CoreError::Store {
                            reason: format!(
                                "invalid workflow version for recovery: {error}",
                                error = "<redacted>"
                            ),
                        }
                    })?);
                let value = invoke(
                    &self.transport,
                    context,
                    "executionStore",
                    "lookupWorkflow",
                    json!([view.metadata.scope, view.metadata.workflow_id, selector]),
                )
                .await?;
                let record: WorkflowRegistryRecord =
                    from_value(value).map_err(|_| definition_mismatch(&key))?;
                record.validate().map_err(|_| definition_mismatch(&key))?;
                let registration = record.registration;
                if registration.definition_id != key.0
                    || registration.version.to_string() != key.1
                    || registration.scope != view.metadata.scope
                {
                    return Err(definition_mismatch(&key));
                }
                let registered_hash = registration
                    .artifact
                    .digest
                    .as_str()
                    .strip_prefix("sha256:")
                    .ok_or_else(|| definition_mismatch(&key))?
                    .to_owned();
                let is_graph = matches!(&registration.program, WorkflowProgram::Graph { .. });
                let definition = match &registration.program {
                    WorkflowProgram::Graph { document } => {
                        if view
                            .definition_hash
                            .strip_prefix("sha256:")
                            .unwrap_or(&view.definition_hash)
                            != registered_hash
                        {
                            return Err(definition_mismatch(&key));
                        }
                        Arc::new(document.clone())
                    }
                    WorkflowProgram::Extension { owner_key } => {
                        let program = view
                            .program
                            .as_ref()
                            .ok_or_else(|| definition_mismatch(&key))?;
                        let binding = view
                            .pins
                            .definition
                            .as_ref()
                            .ok_or_else(|| definition_mismatch(&key))?;
                        let expected_binding = registration
                            .binding()
                            .map_err(|_| definition_mismatch(&key))?;
                        let projection_hash = DocumentHash::definition_hash(&view.definition)
                            .map_err(|_| definition_mismatch(&key))?;
                        if program.owner_key.as_str() != owner_key.as_str() {
                            return Err(definition_mismatch(&key));
                        }
                        if program.workflow_revision != registration.artifact.digest.to_string() {
                            return Err(definition_mismatch(&key));
                        }
                        if binding != &expected_binding {
                            return Err(definition_mismatch(&key));
                        }
                        if view.definition_hash.as_ref() != projection_hash.as_str() {
                            return Err(definition_mismatch(&key));
                        }
                        view.definition.clone()
                    }
                };
                let cached = CachedWorkflowDefinition {
                    definition_hash: if is_graph {
                        registered_hash
                    } else {
                        view.definition_hash.to_string()
                    },
                    document: definition,
                };
                self.definitions
                    .write()
                    .map_err(|_| CoreError::Store {
                        reason: "remote definition registry is poisoned".into(),
                    })?
                    .insert(key, cached.clone());
                cached
            }
        };
        view.definition = cached.document;
        Ok(view)
    }

    async fn commit_transition(
        &self,
        context: &NodeContext,
        transition: NormalizedTransition<()>,
        lock_fences: &[ResourceLockFence],
        control_receipt: Option<&ControlReceiptCommit>,
        message_update: Option<&MessageUpdateCompletionCommit>,
    ) -> Result<TransitionCommit, CoreError> {
        let view = transition.view.clone();
        let mut wire = transition_wire(&transition)?;
        if !lock_fences.is_empty() {
            let fences = serde_json::to_value(lock_fences).map_err(|error| CoreError::Store {
                reason: error.to_string(),
            })?;
            wire.as_object_mut()
                .ok_or_else(|| CoreError::Store {
                    reason: "serialized execution transition is not an object".into(),
                })?
                .insert("lockFences".into(), fences);
        }
        if let Some(control_receipt) = control_receipt {
            control_receipt.validate(&transition.execution)?;
            let receipt =
                serde_json::to_value(control_receipt).map_err(|error| CoreError::Store {
                    reason: error.to_string(),
                })?;
            let object = wire.as_object_mut().ok_or_else(|| CoreError::Store {
                reason: "serialized execution transition is not an object".into(),
            })?;
            object.insert("controlReceipt".into(), receipt);
        }
        if let Some(message_update) = message_update {
            let completion =
                serde_json::to_value(message_update).map_err(|error| CoreError::Store {
                    reason: error.to_string(),
                })?;
            let object = wire.as_object_mut().ok_or_else(|| CoreError::Store {
                reason: "serialized execution transition is not an object".into(),
            })?;
            object.insert("messageUpdate".into(), completion);
        }
        let value = invoke(
            &self.transport,
            context,
            "executionStore",
            "commit",
            json!([wire]),
        )
        .await?;
        Ok(commit_result(&value, view))
    }
}

#[async_trait]
impl ExecutionWorkflowRegistryStore for RemoteExecutionStore {
    fn register_definition(&self, definition: Arc<WorkflowDocument>, version: &str) {
        let Ok(definition_hash) = DocumentHash::definition_hash(&definition) else {
            return;
        };
        if let Ok(mut definitions) = self.definitions.write() {
            definitions.insert(
                (definition.workflow.id.clone(), version.trim().to_string()),
                CachedWorkflowDefinition {
                    document: definition,
                    definition_hash,
                },
            );
        }
    }

    async fn register_workflow(
        &self,
        record: WorkflowRegistryRecord,
    ) -> Result<RegistrationDecision, CoreError> {
        let value = invoke(
            &self.transport,
            &NodeContext::new(),
            "executionStore",
            "registerWorkflow",
            json!([record]),
        )
        .await?;
        from_value(value)
    }

    async fn lookup_workflow(
        &self,
        scope: &ProductScope,
        definition_id: &str,
        selector: VersionSelector,
    ) -> Result<Option<WorkflowRegistryRecord>, CoreError> {
        let value = invoke(
            &self.transport,
            &NodeContext::new(),
            "executionStore",
            "lookupWorkflow",
            json!([scope, definition_id, selector]),
        )
        .await?;
        if value.is_null() {
            return Ok(None);
        }
        from_value(value).map(Some)
    }

    async fn lookup_workflow_for_start(
        &self,
        scope: &ProductScope,
        definition_id: &str,
        selector: VersionSelector,
    ) -> Result<Option<WorkflowRegistryRecord>, CoreError> {
        let value = invoke(
            &self.transport,
            &NodeContext::new(),
            "executionStore",
            "lookupWorkflowForStart",
            json!([scope, definition_id, selector]),
        )
        .await?;
        if value.is_null() {
            return Ok(None);
        }
        from_value(value).map(Some)
    }

    async fn update_workflow_tag(
        &self,
        scope: &ProductScope,
        mutation: WorkflowTagMutation,
    ) -> Result<TagUpdate, CoreError> {
        let value = invoke(
            &self.transport,
            &NodeContext::new(),
            "executionStore",
            "updateWorkflowTag",
            json!([scope, mutation]),
        )
        .await?;
        from_value(value)
    }

    async fn set_workflow_version_disabled(
        &self,
        scope: &ProductScope,
        mutation: WorkflowVersionMutation,
    ) -> Result<VersionDisableUpdate, CoreError> {
        let value = invoke(
            &self.transport,
            &NodeContext::new(),
            "executionStore",
            "setWorkflowVersionDisabled",
            json!([scope, mutation]),
        )
        .await?;
        from_value(value)
    }

    async fn workflow_tag_history(
        &self,
        scope: &ProductScope,
        workflow_id: &str,
        tag: &str,
    ) -> Result<Vec<TagHistoryEntry>, CoreError> {
        let value = invoke(
            &self.transport,
            &NodeContext::new(),
            "executionStore",
            "workflowTagHistory",
            json!([scope, workflow_id, tag]),
        )
        .await?;
        from_value(value)
    }

    async fn list_workflow_versions(
        &self,
        scope: &ProductScope,
        query: WorkflowVersionsQuery,
    ) -> Result<WorkflowVersionPage, CoreError> {
        let value = invoke(
            &self.transport,
            &NodeContext::new(),
            "executionStore",
            "listWorkflowVersions",
            json!([scope, query]),
        )
        .await?;
        from_value(value)
    }

    async fn register_entity(
        &self,
        record: EntityRegistryRecord,
    ) -> Result<EntityRegistrationDecision, CoreError> {
        let value = invoke(
            &self.transport,
            &NodeContext::new(),
            "executionStore",
            "registerEntity",
            json!([record]),
        )
        .await?;
        from_value(value)
    }

    async fn lookup_entity(
        &self,
        scope: &ProductScope,
        definition_id: &str,
        selector: VersionSelector,
    ) -> Result<Option<EntityRegistryRecord>, CoreError> {
        let value = invoke(
            &self.transport,
            &NodeContext::new(),
            "executionStore",
            "lookupEntity",
            json!([scope, definition_id, selector]),
        )
        .await?;
        if value.is_null() {
            return Ok(None);
        }
        from_value(value).map(Some)
    }
}

#[async_trait]
impl ExecutionControlReceiptStore for RemoteExecutionStore {
    async fn lookup_scoped_control_receipt(
        &self,
        identity: &ControlReceiptIdentity,
    ) -> Result<Option<ControlReceiptRecord>, CoreError> {
        identity.validate()?;
        let value = invoke(
            &self.transport,
            &NodeContext::new(),
            "executionStore",
            "lookupControlReceipt",
            json!([identity]),
        )
        .await?;
        if value.is_null() {
            return Ok(None);
        }
        let record: ControlReceiptRecord = from_value(value)?;
        record.validate()?;
        Ok(Some(record))
    }

    async fn claim_scoped_control_receipt(
        &self,
        request: ControlReceiptClaimRequest,
    ) -> Result<ControlReceiptClaimOutcome, CoreError> {
        request.validate()?;
        let value = invoke(
            &self.transport,
            &NodeContext::new(),
            "executionStore",
            "claimControlReceipt",
            json!([&request]),
        )
        .await?;
        let outcome: ControlReceiptClaimOutcome = from_value(value)?;
        match &outcome {
            ControlReceiptClaimOutcome::Claimed { claim } => {
                claim.validate()?;
                if claim.identity != request.identity
                    || claim.fingerprint != request.fingerprint
                    || claim.owner_id != request.owner_id
                {
                    return Err(CoreError::Store {
                        reason: "PortBridge returned a claim for another control request".into(),
                    });
                }
            }
            ControlReceiptClaimOutcome::Existing { record } => record.validate()?,
            ControlReceiptClaimOutcome::Conflict { fingerprint }
            | ControlReceiptClaimOutcome::InProgress { fingerprint, .. } => {
                Component::validate(fingerprint, "control fingerprint")?;
            }
        }
        Ok(outcome)
    }

    async fn renew_scoped_control_receipt_claim(
        &self,
        claim: &ControlReceiptClaim,
        lease_ms: u64,
    ) -> Result<Option<ControlReceiptClaim>, CoreError> {
        claim.validate()?;
        if lease_ms == 0 {
            return Err(CoreError::InvalidCommand {
                reason: "control receipt claim lease must be positive".into(),
            });
        }
        let value = invoke(
            &self.transport,
            &NodeContext::new(),
            "executionStore",
            "renewControlReceiptClaim",
            json!([claim, lease_ms]),
        )
        .await?;
        if value.is_null() {
            return Ok(None);
        }
        let renewed: ControlReceiptClaim = from_value(value)?;
        renewed.validate()?;
        if renewed.identity != claim.identity
            || renewed.fingerprint != claim.fingerprint
            || renewed.owner_id != claim.owner_id
            || renewed.fence != claim.fence
            || renewed.expires_at <= claim.expires_at
        {
            return Err(CoreError::ExecutionConflict);
        }
        Ok(Some(renewed))
    }

    async fn persist_scoped_control_receipt(
        &self,
        claim: &ControlReceiptClaim,
        receipt: &[u8],
    ) -> Result<(), CoreError> {
        claim.validate()?;
        if receipt.is_empty() {
            return Err(CoreError::InvalidCommand {
                reason: "control receipt payload must not be empty".into(),
            });
        }
        invoke_unit(
            &self.transport,
            &NodeContext::new(),
            "executionStore",
            "persistControlReceipt",
            json!([claim, receipt]),
        )
        .await
    }

    async fn release_scoped_control_receipt_claim(
        &self,
        claim: &ControlReceiptClaim,
    ) -> Result<(), CoreError> {
        claim.validate()?;
        invoke_unit(
            &self.transport,
            &NodeContext::new(),
            "executionStore",
            "releaseControlReceiptClaim",
            json!([claim]),
        )
        .await
    }
}

#[async_trait]
impl ExecutionJournalStore for RemoteExecutionStore {
    fn capabilities(&self) -> PersistenceCapabilities {
        PersistenceCapabilities {
            atomic_commit: true,
            idempotent_commit: true,
            replay: true,
            leases: true,
            outbox: true,
            migration_apply: false,
        }
    }

    async fn load(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Option<ExecutionView>, CoreError> {
        let value = invoke(
            &self.transport,
            context,
            "executionStore",
            "load",
            json!([execution]),
        )
        .await?;
        if value.is_null() {
            return Ok(None);
        }
        let decoded = decode_execution_view(value)?;
        let view = self.hydrate_definition(context, decoded).await?;
        Ok(Some(view))
    }

    async fn list_executions(
        &self,
        context: &NodeContext,
        workflow_id: Option<&str>,
        statuses: &[String],
        limit: usize,
    ) -> Result<Vec<ExecutionView>, CoreError> {
        let value = invoke(
            &self.transport,
            context,
            "executionStore",
            "listExecutions",
            json!([workflow_id, statuses, limit]),
        )
        .await?;
        let items = value.as_array().ok_or_else(|| CoreError::Store {
            reason: "remote execution list is not an array".into(),
        })?;
        let mut executions = Vec::with_capacity(items.len());
        for item in items {
            let view = decode_execution_view(item.clone())?;
            executions.push(self.hydrate_definition(context, view).await?);
        }
        Ok(executions)
    }

    async fn start(
        &self,
        context: &NodeContext,
        request: StartRequest,
    ) -> Result<InvocationReceipt, CoreError> {
        let version = if request.view.metadata.version.is_empty() {
            "1.0.0"
        } else {
            request.view.metadata.version.as_str()
        };
        self.register_definition(request.view.definition.clone(), version);
        let execution = request.view.execution.clone();
        let rust_view = rust_view(&request.view)?;
        let value = invoke(
            &self.transport,
            context,
            "executionStore",
            "start",
            json!([json!({
                "execution": execution,
                "input": request.view.event,
                "idempotencyKey": idempotency_string(&request.idempotency),
                "workflowId": request.view.metadata.workflow_id,
                "workflowVersion": request.view.metadata.version,
                "rustView": rust_view,
                "jobs": request.jobs.iter().map(job_wire).collect::<Vec<_>>(),
            })]),
        )
        .await?;
        let duplicate = value
            .get("duplicate")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        Ok(InvocationReceipt {
            execution,
            outcome: if duplicate {
                InvocationOutcome::Deduplicated
            } else {
                InvocationOutcome::Created
            },
            view: request.view,
        })
    }

    async fn commit(
        &self,
        context: &NodeContext,
        transition: NormalizedTransition<()>,
    ) -> Result<TransitionCommit, CoreError> {
        self.commit_transition(context, transition, &[], None, None)
            .await
    }

    async fn commit_delta(
        &self,
        context: &NodeContext,
        delta: TransitionDelta,
        effects: Effects,
    ) -> Result<TransitionCommit, CoreError> {
        if let Some(control_receipt) = &delta.control_receipt {
            control_receipt.validate(&delta.execution)?;
            if let Some(existing) = self
                .lookup_scoped_control_receipt(&control_receipt.claim.identity)
                .await?
                && existing.applied_revision.is_some()
            {
                if existing.fingerprint != control_receipt.claim.fingerprint
                    || existing.receipt != control_receipt.receipt_template
                    || existing.applied_revision != Some(delta.revision)
                {
                    return Err(CoreError::ExecutionConflict);
                }
                let view = self
                    .load(context, &delta.execution)
                    .await?
                    .ok_or(CoreError::ExecutionNotFound)?;
                if view.revision < delta.revision {
                    return Err(CoreError::ExecutionConflict);
                }
                return Ok(TransitionCommit {
                    view,
                    committed: false,
                });
            }
        }
        let before = self
            .load(context, &delta.execution)
            .await?
            .ok_or(CoreError::ExecutionNotFound)?;
        let view = delta.materialize(&before)?;
        let mut jobs = effects.jobs;
        jobs.extend(
            effects
                .outbox
                .into_iter()
                .map(OutboxMessage::into_job)
                .collect::<Result<Vec<_>, _>>()?,
        );
        let control_receipt = delta.control_receipt;
        let message_update = delta.message_update;
        let lock_fences = delta.lock_fences;
        self.commit_transition(
            context,
            NormalizedTransition {
                transition_id: delta.transition_id,
                execution: delta.execution.clone(),
                invocation_id: delta.invocation_id,
                fencing_token: delta.fencing_token,
                engine_instance_id: delta.engine_instance_id,
                engine_epoch: delta.engine_epoch,
                expected_revision: delta.expected_revision,
                view,
                jobs,
                events: effects.events,
                state_mutation: delta.state_mutation,
                value: (),
            },
            &lock_fences,
            control_receipt.as_ref(),
            message_update.as_ref(),
        )
        .await
    }

    async fn last_successful_execution(
        &self,
        workflow_id: &str,
        from: DateTime<Utc>,
        until: DateTime<Utc>,
    ) -> Result<Option<SuccessfulExecutionRef>, CoreError> {
        let context = NodeContext::new();
        let value = invoke(
            &self.transport,
            &context,
            "executionStore",
            "lastSuccessfulExecution",
            json!([
                workflow_id,
                from.timestamp_millis(),
                until.timestamp_millis()
            ]),
        )
        .await?;
        if value.is_null() {
            return Ok(None);
        }
        Ok(Some(SuccessfulExecutionRef {
            execution: from_value(value.get("execution").cloned().unwrap_or(Value::Null))?,
            finished_at: millis_date(
                value
                    .get("finishedAt")
                    .and_then(Value::as_i64)
                    .unwrap_or_default(),
            )?,
            fully_skipped: false,
        }))
    }

    async fn replay_events(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Vec<ExecutionEvent>, CoreError> {
        invoke(
            &self.transport,
            context,
            "executionStore",
            "replayEvents",
            json!([execution]),
        )
        .await
        .and_then(|value| decode_execution_events(&value))
    }

    async fn replay_events_page(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        after_sequence: Option<u64>,
        limit: usize,
    ) -> Result<ExecutionEventPage, CoreError> {
        invoke(
            &self.transport,
            context,
            "executionStore",
            "replayEventsPage",
            json!([execution, after_sequence, limit]),
        )
        .await
        .and_then(|value| decode_execution_event_page(&value))
    }

    async fn commit_batch(
        &self,
        context: &NodeContext,
        transitions: Vec<NormalizedTransition<()>>,
    ) -> Vec<BatchCommitResult> {
        let wires = match transitions
            .iter()
            .map(transition_wire)
            .collect::<Result<Vec<_>, _>>()
        {
            Ok(wires) => wires,
            Err(error) => {
                return transitions
                    .into_iter()
                    .map(|transition| BatchCommitResult {
                        transition_id: transition.transition_id,
                        outcome: Err(CoreError::Store {
                            reason: error.to_string(),
                        }),
                    })
                    .collect();
            }
        };
        let result = invoke(
            &self.transport,
            context,
            "executionStore",
            "commitBatch",
            json!([wires]),
        )
        .await;
        match result {
            Ok(value) => match value.as_array() {
                Some(results) => transitions
                    .into_iter()
                    .enumerate()
                    .map(|(index, transition)| BatchCommitResult {
                        transition_id: transition.transition_id.clone(),
                        outcome: results
                            .get(index)
                            .cloned()
                            .ok_or_else(|| CoreError::Store {
                                reason: "remote batch response has fewer results than transitions"
                                    .into(),
                            })
                            .map(|result| commit_result(&result, transition.view)),
                    })
                    .collect(),
                None => transitions
                    .into_iter()
                    .map(|transition| BatchCommitResult {
                        transition_id: transition.transition_id,
                        outcome: Err(CoreError::Store {
                            reason: "remote batch response is not an array".into(),
                        }),
                    })
                    .collect(),
            },
            Err(error) => transitions
                .into_iter()
                .map(|transition| BatchCommitResult {
                    transition_id: transition.transition_id,
                    outcome: Err(CoreError::Store {
                        reason: error.to_string(),
                    }),
                })
                .collect(),
        }
    }

    async fn pending_gate(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Option<PendingGate>, CoreError> {
        let value = invoke(
            &self.transport,
            context,
            "executionStore",
            "pendingGate",
            json!([execution]),
        )
        .await?;
        if value.is_null() {
            return Ok(None);
        }
        from_value(value).map(Some)
    }
}

#[async_trait]
impl ExecutionClaimsAndGatesStore for RemoteExecutionStore {
    async fn hold_pending_gate(
        &self,
        context: &NodeContext,
        request: PendingGateHoldRequest,
    ) -> Result<PendingGateReceipt, CoreError> {
        invoke(
            &self.transport,
            context,
            "executionStore",
            "holdPendingGate",
            json!([{
                "execution": request.execution,
                "scope": request.scope,
                "gateId": request.gate_id,
                "reason": request.reason,
                "expectedRevision": request.expected_revision,
                "idempotencyKey": request.idempotency_key,
                "now": request.now.timestamp_millis(),
            }]),
        )
        .await
        .and_then(from_value)
    }

    async fn release_pending_gate(
        &self,
        context: &NodeContext,
        request: PendingGateReleaseRequest,
    ) -> Result<PendingGateReceipt, CoreError> {
        invoke(
            &self.transport,
            context,
            "executionStore",
            "releasePendingGate",
            json!([{
                "execution": request.execution,
                "scope": request.scope,
                "gateId": request.gate_id,
                "expectedRevision": request.expected_revision,
                "idempotencyKey": request.idempotency_key,
                "now": request.now.timestamp_millis(),
            }]),
        )
        .await
        .and_then(from_value)
    }

    async fn claim(
        &self,
        context: &NodeContext,
        request: NodeClaimRequest,
    ) -> Result<Option<NodeClaim>, CoreError> {
        let value = invoke(
            &self.transport,
            context,
            "executionStore",
            "claim",
            json!([json!({
                "execution": request.execution,
                "node": request.node,
                "invocationId": request.invocation_id,
                "generation": request.generation,
                "ownerId": request.owner_id,
                "engineInstanceId": request.engine_instance_id,
                "engineEpoch": request.engine_epoch,
                "fencingToken": request.fencing_token.as_ref().map(|token| token.0.to_string()),
                "now": request.now.timestamp_millis(),
                "leaseDurationMs": request.lease_duration.as_millis(),
            })]),
        )
        .await?;
        if value.is_null() {
            return Ok(None);
        }
        let claim = decode_claim(&value)?;
        Ok(Some(claim))
    }

    async fn renew_claim(
        &self,
        context: &NodeContext,
        request: NodeClaimRenewal,
    ) -> Result<Option<NodeClaim>, CoreError> {
        let value = invoke(
            &self.transport,
            context,
            "executionStore",
            "renewClaim",
            json!([json!({
                "execution": request.execution,
                "invocationId": request.invocation_id,
                "ownerId": request.owner_id,
                "engineInstanceId": request.engine_instance_id,
                "engineEpoch": request.engine_epoch,
                "fencingToken": request.fencing_token.0.to_string(),
                "now": request.now.timestamp_millis(),
                "leaseDurationMs": request.lease_duration.as_millis(),
            })]),
        )
        .await?;
        if value.is_null() {
            return Ok(None);
        }
        Ok(Some(decode_claim(&value)?))
    }

    async fn release_claim(
        &self,
        context: &NodeContext,
        request: NodeClaimRelease,
    ) -> Result<(), CoreError> {
        invoke_unit(
            &self.transport,
            context,
            "executionStore",
            "releaseClaim",
            json!([
                request.execution,
                request.invocation_id,
                request.owner_id,
                request.engine_instance_id,
                request.engine_epoch,
                request.fencing_token.0.to_string()
            ]),
        )
        .await
    }
}

#[async_trait]
impl ExecutionMessageUpdateStore for RemoteExecutionStore {
    async fn admit_message_update(
        &self,
        context: &NodeContext,
        scope: &ProductScope,
        request: UpdateRequest,
        max_per_execution: u64,
        max_per_scope: u64,
    ) -> Result<MessageUpdateAdmission, CoreError> {
        let value = invoke(
            &self.transport,
            context,
            "executionStore",
            "admitMessageUpdate",
            json!([scope, request, max_per_execution, max_per_scope]),
        )
        .await?;
        let mut admission: MessageUpdateAdmission = from_value(value)?;
        admission.snapshot = self.hydrate_definition(context, admission.snapshot).await?;
        Ok(admission)
    }

    async fn lookup_message_update(
        &self,
        scope: &ProductScope,
        request: &UpdateRequest,
    ) -> Result<Option<MessageUpdateAdmission>, CoreError> {
        let context = NodeContext::new();
        let value = invoke(
            &self.transport,
            &context,
            "executionStore",
            "lookupMessageUpdate",
            json!([scope, request]),
        )
        .await?;
        if value.is_null() {
            return Ok(None);
        }
        let mut admission: MessageUpdateAdmission = from_value(value)?;
        admission.snapshot = self
            .hydrate_definition(&context, admission.snapshot)
            .await?;
        Ok(Some(admission))
    }

    async fn claim_message_update(
        &self,
        context: &NodeContext,
        scope: &ProductScope,
        execution: &ExecutionRef,
        update_id: &str,
        lease: TimeDuration,
    ) -> Result<bool, CoreError> {
        let lease_ms = u64::try_from(lease.as_millis()).map_err(|_| CoreError::InvalidCommand {
            reason: "message update lease is too long".into(),
        })?;
        let value = invoke(
            &self.transport,
            context,
            "executionStore",
            "claimMessageUpdate",
            json!([scope, execution, update_id, lease_ms]),
        )
        .await?;
        value.as_bool().ok_or_else(|| CoreError::Store {
            reason: "remote update claim is not boolean".into(),
        })
    }

    async fn release_message_update_claim(
        &self,
        scope: &ProductScope,
        execution: &ExecutionRef,
        update_id: &str,
    ) -> Result<(), CoreError> {
        let context = NodeContext::new();
        invoke_unit(
            &self.transport,
            &context,
            "executionStore",
            "releaseMessageUpdateClaim",
            json!([scope, execution, update_id]),
        )
        .await
    }

    async fn message_update_result(
        &self,
        scope: &ProductScope,
        execution: &ExecutionRef,
        update_id: &str,
    ) -> Result<Option<UpdateResult>, CoreError> {
        let context = NodeContext::new();
        let value = invoke(
            &self.transport,
            &context,
            "executionStore",
            "messageUpdateResult",
            json!([scope, execution, update_id]),
        )
        .await?;
        if value.is_null() {
            return Ok(None);
        }
        from_value(value).map(Some)
    }
}

#[async_trait]
impl ExecutionFlowControlStore for RemoteExecutionStore {
    async fn sweep_outbox(&self, context: &NodeContext) -> Result<usize, CoreError> {
        invoke(
            &self.transport,
            context,
            "executionStore",
            "sweepOutbox",
            json!([]),
        )
        .await
        .and_then(from_value)
    }
}

#[async_trait]
impl ExecutionRetentionStore for RemoteExecutionStore {
    async fn retention_marks(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Option<RetentionMarks>, CoreError> {
        invoke(
            &self.transport,
            context,
            "executionStore",
            "retentionMarks",
            json!([execution]),
        )
        .await
        .and_then(from_value)
    }

    async fn compact_journal(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        safe_point: &SafePoint,
    ) -> Result<usize, CoreError> {
        invoke(
            &self.transport,
            context,
            "executionStore",
            "compactJournal",
            json!([execution, safe_point.compactable_below]),
        )
        .await
        .and_then(from_value)
    }

    async fn purge_execution(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        scope: PurgeScope,
    ) -> Result<PurgeReport, CoreError> {
        invoke(
            &self.transport,
            context,
            "executionStore",
            "purgeExecution",
            json!([
                execution,
                serde_json::to_value(scope).map_err(serialize_error)?
            ]),
        )
        .await
        .and_then(from_value)
    }
}

#[async_trait]
impl ExecutionEventIngressStore for RemoteExecutionStore {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contracts::durable_signals::UpdateCompletion;
    use crate::contracts::port_bridge::{PortBridgeHealth, PortBridgeRequest, PortBridgeTransport};
    use crate::contracts::ports::{
        ControlReceiptClaim, ControlReceiptCommit, ControlReceiptIdentity,
    };
    use crate::domain::context::ProductScope;
    use crate::domain::state::{
        FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot, FencingToken,
    };
    use crate::domain::workflow::WorkflowStatus;
    use serde_json::json;
    use std::fs;
    use std::io::ErrorKind as IoErrorKind;
    use std::path::PathBuf;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct CommitCapture {
        request: Mutex<Option<PortBridgeRequest>>,
    }

    struct WorkflowLookupCapture {
        request: Mutex<Option<PortBridgeRequest>>,
    }

    #[async_trait]
    impl PortBridgeTransport for CommitCapture {
        async fn invoke(&self, request: PortBridgeRequest) -> Result<Value, CoreError> {
            *self.request.lock().expect("request lock") = Some(request);
            Ok(json!({ "revision": 2 }))
        }

        async fn capabilities(&self) -> Result<Vec<String>, CoreError> {
            Ok(Vec::new())
        }

        async fn health(&self) -> Result<PortBridgeHealth, CoreError> {
            Ok(PortBridgeHealth {
                ok: true,
                status: "ready".into(),
                reason: None,
            })
        }
    }

    #[async_trait]
    impl PortBridgeTransport for WorkflowLookupCapture {
        async fn invoke(&self, request: PortBridgeRequest) -> Result<Value, CoreError> {
            *self.request.lock().expect("request lock") = Some(request);
            Ok(Value::Null)
        }

        async fn capabilities(&self) -> Result<Vec<String>, CoreError> {
            Ok(Vec::new())
        }

        async fn health(&self) -> Result<PortBridgeHealth, CoreError> {
            Ok(PortBridgeHealth {
                ok: true,
                status: "ready".into(),
                reason: None,
            })
        }
    }

    struct FileBackedControlAuthority {
        path: PathBuf,
        lose_next_commit_response: AtomicBool,
    }

    #[async_trait]
    impl PortBridgeTransport for FileBackedControlAuthority {
        async fn invoke(&self, request: PortBridgeRequest) -> Result<Value, CoreError> {
            if request.port != "executionStore" {
                return Err(CoreError::Store {
                    reason: "unexpected PortBridge port".into(),
                });
            }
            match request.operation.as_str() {
                "commit" => {
                    let transition =
                        request
                            .args
                            .get(0)
                            .cloned()
                            .ok_or_else(|| CoreError::Store {
                                reason: "commit transition is missing".into(),
                            })?;
                    let control_receipt =
                        transition.get("controlReceipt").cloned().ok_or_else(|| {
                            CoreError::Store {
                                reason: "control receipt is missing".into(),
                            }
                        })?;
                    let revision = transition["view"]["revision"].as_i64().ok_or_else(|| {
                        CoreError::Store {
                            reason: "view revision is missing".into(),
                        }
                    })?;
                    let identity = control_receipt["claim"]["identity"].clone();
                    let record = json!({
                        "fingerprint": control_receipt["claim"]["fingerprint"],
                        "receipt": control_receipt["receiptTemplate"],
                        "appliedRevision": revision,
                        "appliedAt": Utc::now(),
                    });
                    let journal = transition["events"].clone();
                    let authority_record = json!({
                        "identity": identity,
                        "transition": transition,
                        "journal": journal,
                        "record": record,
                    });
                    let temporary = self.path.with_extension("json.tmp");
                    fs::write(
                        &temporary,
                        serde_json::to_vec(&authority_record).map_err(|error| {
                            CoreError::Store {
                                reason: error.to_string(),
                            }
                        })?,
                    )
                    .map_err(|error| CoreError::Store {
                        reason: error.to_string(),
                    })?;
                    fs::rename(&temporary, &self.path).map_err(|error| CoreError::Store {
                        reason: error.to_string(),
                    })?;

                    if self.lose_next_commit_response.swap(false, Ordering::SeqCst) {
                        return Err(CoreError::Store {
                            reason: "simulated lost commit response".into(),
                        });
                    }
                    Ok(json!({ "revision": revision, "duplicate": false }))
                }
                "lookupControlReceipt" => {
                    let Some(identity) = request.args.get(0) else {
                        return Err(CoreError::Store {
                            reason: "receipt identity is missing".into(),
                        });
                    };
                    let bytes = match fs::read(&self.path) {
                        Ok(bytes) => bytes,
                        Err(error) if error.kind() == IoErrorKind::NotFound => {
                            return Ok(Value::Null);
                        }
                        Err(error) => {
                            return Err(CoreError::Store {
                                reason: error.to_string(),
                            });
                        }
                    };
                    let authority_record: Value =
                        serde_json::from_slice(&bytes).map_err(|error| CoreError::Store {
                            reason: error.to_string(),
                        })?;
                    if &authority_record["identity"] != identity {
                        return Ok(Value::Null);
                    }
                    Ok(authority_record["record"].clone())
                }
                operation => Err(CoreError::Store {
                    reason: format!("unexpected PortBridge operation: {operation}"),
                }),
            }
        }

        async fn capabilities(&self) -> Result<Vec<String>, CoreError> {
            Ok(Vec::new())
        }

        async fn health(&self) -> Result<PortBridgeHealth, CoreError> {
            Ok(PortBridgeHealth {
                ok: true,
                status: "ready".into(),
                reason: None,
            })
        }
    }

    fn view() -> ExecutionView {
        serde_json::from_value(json!({
            "schema_version": 1,
            "execution": {"executionId": "remote-control", "runId": "run-0"},
            "definition": {"api_version": "1.0.0", "workflow": {"id": "remote-control", "event_schema": {"type": "object"}}, "nodes": []},
            "event": {},
            "context": {},
            "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
            "feature_decision_snapshot": serde_json::to_value(FeatureDecisionSnapshot::empty()).expect("snapshot"),
            "state": {},
            "metadata": {
                "now": "2026-01-02T03:04:05Z",
                "workflowId": "remote-control",
                "version": "1.0.0",
                "featureDecisionCatalogDigest": FEATURE_DECISION_CATALOG_DIGEST,
                "featureDecisionSnapshot": serde_json::to_value(FeatureDecisionSnapshot::empty()).expect("metadata snapshot")
            },
            "status": "running",
            "revision": 1,
            "pending_invocations": {},
            "timeline": [],
            "nodes": {}
        }))
        .expect("execution view")
    }

    #[tokio::test]
    async fn remote_commit_serializes_control_receipt_metadata() {
        let before = view();
        let transport = Arc::new(CommitCapture {
            request: Mutex::new(None),
        });
        let store = RemoteExecutionStore::new(transport.clone());
        let mut after = before.clone();
        after.revision = 2;
        after.status = WorkflowStatus::Paused;
        let control_receipt = ControlReceiptCommit {
            claim: ControlReceiptClaim {
                identity: ControlReceiptIdentity {
                    scope: ProductScope::new("org", "project", "test").expect("scope"),
                    execution: before.execution.clone(),
                    command_id: "pause-command".into(),
                },
                fingerprint: "sha256:pause".into(),
                owner_id: "host-1".into(),
                fence: 1,
                expires_at: Utc::now() + chrono::Duration::seconds(30),
            },
            receipt_template: vec![1, 2, 3],
        };
        let expected_receipt =
            serde_json::to_value(&control_receipt).expect("serialize control receipt");
        let message_update = MessageUpdateCompletionCommit {
            update_id: "update-1".into(),
            completion: UpdateCompletion {
                result: Ok(json!({"approved": true})),
                event: None,
                context: None,
                variables: None,
                metadata: None,
            },
        };
        let expected_update =
            serde_json::to_value(&message_update).expect("serialize update completion");

        store
            .commit_transition(
                &NodeContext::new(),
                NormalizedTransition {
                    transition_id: "control:pause:remote".into(),
                    execution: before.execution.clone(),
                    invocation_id: None,
                    fencing_token: None,
                    engine_instance_id: None,
                    engine_epoch: None,
                    expected_revision: before.revision,
                    view: after,
                    jobs: Vec::new(),
                    events: Vec::new(),
                    state_mutation: None,
                    value: (),
                },
                &[],
                Some(&control_receipt),
                Some(&message_update),
            )
            .await
            .expect("remote commit");

        let request = transport
            .request
            .lock()
            .expect("request lock")
            .take()
            .expect("captured PortBridge request");
        assert_eq!(request.port, "executionStore");
        assert_eq!(request.operation, "commit");
        assert_eq!(request.args[0]["controlReceipt"], expected_receipt);
        assert_eq!(request.args[0]["messageUpdate"], expected_update);
        assert_eq!(
            request.args[0]["controlReceipt"]["claim"]["identity"]["commandId"],
            "pause-command"
        );
        assert_eq!(
            request.args[0]["controlReceipt"]["receiptTemplate"],
            json!([1, 2, 3])
        );
    }

    #[tokio::test]
    async fn remote_transition_commit_preserves_resource_lock_fences() {
        // Arrange
        let before = view();
        let transport = Arc::new(CommitCapture {
            request: Mutex::new(None),
        });
        let store = RemoteExecutionStore::new(transport.clone());
        let mut after = before.clone();
        after.revision = before.revision + 1;
        let fence = ResourceLockFence {
            lock_key: "resource-a".into(),
            fencing_token: FencingToken(9),
        };

        // Act
        store
            .commit_transition(
                &NodeContext::new(),
                NormalizedTransition {
                    transition_id: "remote-lock-fence".into(),
                    execution: before.execution.clone(),
                    invocation_id: Some("invocation-a".into()),
                    fencing_token: None,
                    engine_instance_id: None,
                    engine_epoch: None,
                    expected_revision: before.revision,
                    view: after,
                    jobs: Vec::new(),
                    events: Vec::new(),
                    state_mutation: None,
                    value: (),
                },
                &[fence],
                None,
                None,
            )
            .await
            .expect("remote commit");
        let request = transport
            .request
            .lock()
            .expect("request lock")
            .take()
            .expect("captured PortBridge request");

        // Assert
        assert_eq!(request.operation, "commit");
        assert_eq!(
            request.args[0]["lockFences"],
            json!([{"lockKey": "resource-a", "fencingToken": 9}])
        );
    }

    #[tokio::test]
    async fn workflow_start_lookup_uses_lifecycle_aware_store_operation() {
        // Arrange
        let scope = ProductScope::new("org", "project", "test").expect("scope");
        let transport = Arc::new(WorkflowLookupCapture {
            request: Mutex::new(None),
        });
        let store = RemoteExecutionStore::new(transport.clone());

        // Act
        let registration = store
            .lookup_workflow_for_start(&scope, "orders", VersionSelector::Latest)
            .await
            .expect("lookup");

        // Assert
        assert!(registration.is_none());
        let request = transport
            .request
            .lock()
            .expect("request lock")
            .clone()
            .expect("bridge request");
        assert_eq!(request.port, "executionStore");
        assert_eq!(request.operation, "lookupWorkflowForStart");
        assert_eq!(
            request.args,
            json!([scope, "orders", VersionSelector::Latest])
        );
    }

    #[tokio::test]
    async fn remote_atomic_authority_recovers_pause_receipt_after_reopen_and_lost_response() {
        let before = view();
        let directory = tempfile::tempdir().expect("authority directory");
        let path = directory.path().join("authority.json");
        let transport = Arc::new(FileBackedControlAuthority {
            path: path.clone(),
            lose_next_commit_response: AtomicBool::new(true),
        });
        let store = RemoteExecutionStore::new(transport);
        let identity = ControlReceiptIdentity {
            scope: ProductScope::new("org", "project", "test").expect("scope"),
            execution: before.execution.clone(),
            command_id: "pause-reopen-command".into(),
        };
        let mut after = before.clone();
        after.revision = 2;
        after.status = WorkflowStatus::Paused;
        let control_receipt = ControlReceiptCommit {
            claim: ControlReceiptClaim {
                identity: identity.clone(),
                fingerprint: "sha256:pause-reopen".into(),
                owner_id: "host-before-restart".into(),
                fence: 1,
                expires_at: Utc::now() + chrono::Duration::seconds(30),
            },
            receipt_template: vec![9, 8, 7],
        };

        let failed_response = store
            .commit_transition(
                &NodeContext::new(),
                NormalizedTransition {
                    transition_id: "control:pause:remote-reopen".into(),
                    execution: before.execution.clone(),
                    invocation_id: None,
                    fencing_token: None,
                    engine_instance_id: None,
                    engine_epoch: None,
                    expected_revision: before.revision,
                    view: after,
                    jobs: Vec::new(),
                    events: Vec::new(),
                    state_mutation: None,
                    value: (),
                },
                &[],
                Some(&control_receipt),
                None,
            )
            .await;
        assert!(failed_response.is_err());

        let persisted: Value = serde_json::from_slice(&fs::read(&path).expect("authority commit"))
            .expect("authority record JSON");
        assert_eq!(persisted["transition"]["view"]["status"], "paused");
        assert_eq!(
            persisted["transition"]["controlReceipt"]["claim"]["fence"],
            1
        );
        assert_eq!(persisted["journal"], persisted["transition"]["events"]);
        assert_eq!(persisted["record"]["appliedRevision"], 2);

        let reopened_store = RemoteExecutionStore::new(Arc::new(FileBackedControlAuthority {
            path,
            lose_next_commit_response: AtomicBool::new(false),
        }));
        let recovered = reopened_store
            .lookup_scoped_control_receipt(&identity)
            .await
            .expect("remote receipt lookup")
            .expect("receipt survived authority reopen");
        assert_eq!(recovered.fingerprint, "sha256:pause-reopen");
        assert_eq!(recovered.receipt, vec![9, 8, 7]);
        assert_eq!(recovered.applied_revision, Some(2));
        assert!(recovered.applied_at.is_some());
    }
}
