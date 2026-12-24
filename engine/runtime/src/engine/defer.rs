use crate::domain::context::{ExecutionRef, InvocationTarget, NodeContext};
use crate::domain::runtime::Idempotency;
use crate::domain::state::{ExecutionView, TimelineEntry};
use crate::domain::utils::JsonMap;
use crate::domain::workflow::{
    DEFER_DEPTH_METADATA_KEY, DeferReceipt, DeferReceiptStatus, EventKind, VersionSelector,
    WorkflowRegistration, WorkflowRegistryRecord, defer_receipts, depth_from_metadata,
    store_defer_receipts, terminal_context,
};
use crate::trigger_expressions::DeferIdempotencyEvaluation;
use serde_json::Value;

use crate::engine::boxed::boxed;
use crate::engine::{CoreError, Engine, StartOptions, TxnMutation, TxnOutcome, WriteMode};

const DEFER_NODE_PREFIX: &str = "__flektor_defer:";
const DEFER_DEPTH_EXCEEDED: &str = "DEFER_DEPTH_EXCEEDED";
const DEFER_TARGET_LOOKUP_FAILED: &str = "DEFER_TARGET_LOOKUP_FAILED";
const DEFER_TARGET_NOT_FOUND: &str = "DEFER_TARGET_NOT_FOUND";
const DEFER_INPUT_EVALUATION_FAILED: &str = "DEFER_INPUT_EVALUATION_FAILED";
const DEFER_IDEMPOTENCY_EVALUATION_FAILED: &str = "DEFER_IDEMPOTENCY_EVALUATION_FAILED";
const DEFER_START_FAILED: &str = "DEFER_START_FAILED";

impl Engine {
    pub(crate) async fn schedule_defers(
        &self,
        context: &NodeContext,
        view: &ExecutionView,
    ) -> Result<(), CoreError> {
        if !view.status.is_terminal() || view.definition.defers.is_empty() {
            return Ok(());
        }
        boxed(|| self.schedule_declared_defers(context, view)).await
    }

    async fn schedule_declared_defers(
        &self,
        context: &NodeContext,
        view: &ExecutionView,
    ) -> Result<(), CoreError> {
        view.definition.validate_defers()?;
        let terminal = terminal_context(view);
        let parent = view.execution.clone();
        let parent_depth = depth_from_metadata(view);

        for spec in &view.definition.defers {
            if !spec.matches(view.status) {
                continue;
            }
            let target = spec.target.clone();
            let evaluated_idempotency = match spec.evaluate_idempotency(&terminal) {
                Ok(value) => value,
                Err(error) => {
                    let idempotency = spec.idempotency_key(&parent, "<evaluation-error>")?;
                    let child = target
                        .derive_execution_in_namespace(&view.metadata.namespace, &idempotency)?;
                    let pending = DeferReceipt::pending(&parent, &spec.id, &child, &idempotency);
                    if self
                        .persist_defer_receipt(context, &parent, pending.clone())
                        .await?
                    {
                        self.persist_defer_receipt(
                            context,
                            &parent,
                            pending.failed(DEFER_IDEMPOTENCY_EVALUATION_FAILED, error.to_string()),
                        )
                        .await?;
                    }
                    continue;
                }
            };
            let idempotency = spec.idempotency_key(&parent, &evaluated_idempotency)?;
            let child =
                target.derive_execution_in_namespace(&view.metadata.namespace, &idempotency)?;
            let pending = DeferReceipt::pending(&parent, &spec.id, &child, &idempotency);
            if !self
                .persist_defer_receipt(context, &parent, pending.clone())
                .await?
            {
                continue;
            }

            if parent_depth >= spec.max_depth {
                self.persist_defer_receipt(
                    context,
                    &parent,
                    pending.failed(
                        DEFER_DEPTH_EXCEEDED,
                        format!(
                            "defer depth {} reached maxDepth {}",
                            parent_depth, spec.max_depth
                        ),
                    ),
                )
                .await?;
                continue;
            }

            let input = match spec.evaluate_input(&terminal) {
                Ok(value) => match value.as_object().cloned() {
                    Some(input) => input,
                    None => {
                        self.persist_defer_receipt(
                            context,
                            &parent,
                            pending.failed(
                                DEFER_INPUT_EVALUATION_FAILED,
                                format!("defer {} input must produce an object", spec.id),
                            ),
                        )
                        .await?;
                        continue;
                    }
                },
                Err(error) => {
                    self.persist_defer_receipt(
                        context,
                        &parent,
                        pending.failed(DEFER_INPUT_EVALUATION_FAILED, error.to_string()),
                    )
                    .await?;
                    continue;
                }
            };

            let registration = match self.lookup_defer_target(view, &target).await {
                Ok(Some(registration)) => registration,
                Ok(None) => {
                    self.persist_defer_receipt(
                        context,
                        &parent,
                        pending.failed(
                            DEFER_TARGET_NOT_FOUND,
                            format!("defer target {} was not found", target.canonical()),
                        ),
                    )
                    .await?;
                    continue;
                }
                Err(error) => {
                    self.persist_defer_receipt(
                        context,
                        &parent,
                        pending.failed(DEFER_TARGET_LOOKUP_FAILED, error.to_string()),
                    )
                    .await?;
                    continue;
                }
            };

            let mut metadata = view.metadata.clone();
            metadata.workflow_id = registration.definition_id.clone();
            metadata.version = registration.version.to_string();
            metadata.root_execution = metadata.root_execution.or_else(|| Some(parent.clone()));
            metadata.parent_execution = Some(parent.clone());
            metadata.visibility_attributes.clear();
            metadata.metadata.insert(
                DEFER_DEPTH_METADATA_KEY.into(),
                Value::from(parent_depth + 1),
            );
            let workflow_context = JsonMap::from_iter([
                (
                    "parentExecutionId".into(),
                    Value::String(parent.execution_id.to_string()),
                ),
                (
                    "parentRunId".into(),
                    Value::String(parent.run_id.to_string()),
                ),
                ("deferId".into(), Value::String(spec.id.clone())),
                (
                    "parentStatus".into(),
                    Value::String(view.status.to_string()),
                ),
            ]);
            let options = StartOptions {
                metadata,
                idempotency: Idempotency::Key(idempotency),
                target: Some(target),
                feature_decision_catalog_digest: view.feature_decision_catalog_digest.clone(),
                feature_decision_snapshot: view.feature_decision_snapshot.clone(),
                ..StartOptions::default()
            };

            match self
                .start_registered_workflow(context, registration, input, workflow_context, options)
                .await
            {
                Ok(receipt) => {
                    let expected_key = pending.idempotency_key.clone();
                    self.persist_defer_receipt(context, &parent, pending.scheduled())
                        .await?;
                    if receipt.execution != child {
                        return Err(CoreError::IdempotencyConflict {
                            execution_id: child.execution_id.to_string(),
                            existing: receipt.execution.execution_id.to_string(),
                            received: expected_key,
                        });
                    }
                }
                Err(error) => {
                    self.persist_defer_receipt(
                        context,
                        &parent,
                        pending.failed(DEFER_START_FAILED, error.to_string()),
                    )
                    .await?;
                }
            }
        }
        Ok(())
    }

    async fn lookup_defer_target(
        &self,
        parent: &ExecutionView,
        target: &InvocationTarget,
    ) -> Result<Option<WorkflowRegistration>, CoreError> {
        let (workflow_id, version) = match target {
            InvocationTarget::WorkflowRun {
                workflow_id,
                version,
                ..
            } => (workflow_id, *version),
            other => {
                return Err(CoreError::UnsupportedTarget {
                    target: other.canonical(),
                });
            }
        };
        let record = self
            .store
            .lookup_workflow(
                &parent.metadata.scope,
                workflow_id,
                VersionSelector::Version(version),
            )
            .await?;
        record
            .map(|record: WorkflowRegistryRecord| {
                record.validate().map_err(|error| CoreError::Store {
                    reason: error.to_string(),
                })?;
                if record.registration.definition_id.as_str() != workflow_id
                    || record.registration.version != version
                    || record.registration.scope != parent.metadata.scope
                {
                    return Err(CoreError::Store {
                        reason: format!(
                            "defer target {} resolved to registration {}@{}",
                            target.canonical(),
                            record.registration.definition_id,
                            record.registration.version
                        ),
                    });
                }
                Ok(record.registration)
            })
            .transpose()
    }

    async fn persist_defer_receipt(
        &self,
        context: &NodeContext,
        parent: &ExecutionRef,
        receipt: DeferReceipt,
    ) -> Result<bool, CoreError> {
        let defer_id = receipt.defer_id.clone();
        let receipt_for_commit = receipt.clone();
        let now = context.execution.now.unwrap_or_else(|| self.clock.now());
        let txn = self
            .commit_with_lane(context, parent, move |mut current| {
                let receipt = receipt_for_commit.clone();
                let defer_id = defer_id.clone();
                async move {
                    let mut receipts = defer_receipts(&current.state)?;
                    if let Some(existing) = receipts.get(&defer_id) {
                        if existing.parent_execution_id != receipt.parent_execution_id
                            || existing.child_execution_id != receipt.child_execution_id
                            || existing.idempotency_key != receipt.idempotency_key
                        {
                            return Err(CoreError::IdempotencyConflict {
                                execution_id: current.execution.execution_id.to_string(),
                                existing: existing.idempotency_key.clone(),
                                received: receipt.idempotency_key.clone(),
                            });
                        }
                        let should_attempt = existing.status == DeferReceiptStatus::Pending;
                        if !should_attempt || existing.status == receipt.status {
                            return Ok(TxnOutcome::Noop {
                                snapshot: Box::new(current),
                                value: should_attempt,
                            });
                        }
                    }
                    receipts.insert(defer_id.clone(), receipt.clone());
                    store_defer_receipts(&mut current.state, &receipts)?;
                    current.revision += 1;
                    let terminal_status = current.status.to_string();
                    let event_kind = match receipt.status {
                        DeferReceiptStatus::Pending => EventKind::DeferRequested,
                        DeferReceiptStatus::Scheduled => EventKind::DeferScheduled,
                        DeferReceiptStatus::Failed => EventKind::DeferFailed,
                    };
                    current.timeline_mut().push(TimelineEntry {
                        kind: event_kind,
                        node_id: format!("{DEFER_NODE_PREFIX}{defer_id}"),
                        at: now,
                        terminal_status,
                        error_message: receipt.error_message.clone().unwrap_or_default(),
                        matched_trigger: JsonMap::from_iter([
                            ("deferId".into(), Value::String(defer_id)),
                            (
                                "childExecutionId".into(),
                                Value::String(receipt.child_execution_id.clone()),
                            ),
                            (
                                "idempotencyKey".into(),
                                Value::String(receipt.idempotency_key.clone()),
                            ),
                            (
                                "status".into(),
                                Value::String(receipt.status.as_str().into()),
                            ),
                        ])
                        .into(),
                        ..TimelineEntry::default()
                    });
                    Ok(TxnOutcome::commit(TxnMutation {
                        expected_revision: current.revision - 1,
                        snapshot: current,
                        jobs: Vec::new(),
                        write: WriteMode::Lifecycle,
                        state_mutation: None,
                        value: true,
                    }))
                }
            })
            .await?;
        Ok(txn.value)
    }
}

trait DeferReceiptStatusExt {
    fn as_str(&self) -> &'static str;
}

impl DeferReceiptStatusExt for DeferReceiptStatus {
    fn as_str(&self) -> &'static str {
        match self {
            DeferReceiptStatus::Pending => "pending",
            DeferReceiptStatus::Scheduled => "scheduled",
            DeferReceiptStatus::Failed => "failed",
        }
    }
}
