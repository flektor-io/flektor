//! The durable source-of-truth contract for executions and coordination state.

use crate::domain::context::{ExecutionRef, NodeContext, ProductScope};
use crate::domain::deployment::RolloutDecision;
use crate::domain::entity::{EntityRegistrationDecision, EntityRegistryRecord};
use crate::domain::error::CoreError;
use crate::domain::state::{
    ExecutionView, Incident, NodeClaim, PendingGate, RetentionMarks, SafePoint, StateKeys,
};
use crate::domain::workflow::{
    RegistrationDecision, SourceBindingRecord, SourceBindingRef, SourceBindingStatus,
    TagHistoryEntry, TagUpdate, VersionDisableUpdate, VersionSelector, WorkflowDocument,
    WorkflowRegistryRecord, WorkflowStatus, WorkflowTagMutation, WorkflowVersionMutation,
    WorkflowVersionPage, WorkflowVersionsQuery,
};
use crate::durable_signals::{MessageUpdateAdmission, UpdateRequest, UpdateResult};
use crate::ports::execution::effects::{
    ChainedTransition, Effects, TransitionCommit, TransitionDelta,
};
use crate::ports::execution::events::{EventDelivery, FlowControlReleaseStats, ReleaseFlowControl};
use crate::ports::execution::models::{
    BatchCommitResult, ExecutionEvent, ExecutionEventPage, ExecutionScanCursor, ExecutionScanPage,
    ExternalExecutionJournalClaim, ExternalExecutionJournalClaimOutcome,
    ExternalExecutionJournalRequest, InvocationReceipt, MAX_EXTERNAL_EXECUTION_RECEIPT_BYTES,
    MigrationReceiptRecord, NodeClaimRelease, NodeClaimRenewal, NodeClaimRequest,
    OrganizationRegistrationRemoval, PersistenceCapabilities, StartRequest, SuccessfulExecutionRef,
};
use crate::ports::execution::queue::{
    EventIngressPlan, EventIngressRequest, EventIngressWake, OpenWait, PendingGateHoldRequest,
    PendingGateReceipt, PendingGateReleaseRequest, PurgeReport, PurgeScope, SignalIngressPlan,
    SignalIngressRequest,
};
use crate::ports::execution::terminal::TerminalWakeup;
use crate::ports::execution::transition::NormalizedTransition;
use crate::ports::runtime::EventWaitRequest;
use crate::ports::{
    ControlReceiptClaim, ControlReceiptClaimOutcome, ControlReceiptClaimRequest,
    ControlReceiptIdentity, ControlReceiptRecord, MAX_EXECUTION_SCAN_PAGE_SIZE,
};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::stream::BoxStream;
use std::sync::Arc;
use std::time::Duration;

/// Workflow, entity, version, and source-binding registration and lookup.
#[async_trait]
pub trait ExecutionWorkflowRegistryStore: Send + Sync {
    fn register_definition(&self, _definition: Arc<WorkflowDocument>, _version: &str) {}

    /// Removes workflow, entity, and source-binding registrations owned by an organization.
    async fn remove_organization_registrations(
        &self,
        _organization_id: &str,
    ) -> Result<OrganizationRegistrationRemoval, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "organization registration removal".into(),
        })
    }

    async fn count_organization_registrations(
        &self,
        _organization_id: &str,
    ) -> Result<OrganizationRegistrationRemoval, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "organization registration inventory".into(),
        })
    }

    async fn register_workflow(
        &self,
        _record: WorkflowRegistryRecord,
    ) -> Result<RegistrationDecision, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "WorkflowRegistry persistence".into(),
        })
    }

    async fn register_entity(
        &self,
        _record: EntityRegistryRecord,
    ) -> Result<EntityRegistrationDecision, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "EntityRegistry persistence".into(),
        })
    }

    async fn register_source_binding(
        &self,
        _record: SourceBindingRecord,
    ) -> Result<SourceBindingRecord, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "SourceBinding persistence".into(),
        })
    }

    async fn set_source_binding_status(
        &self,
        _binding: &SourceBindingRef,
        _status: SourceBindingStatus,
    ) -> Result<SourceBindingRecord, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "SourceBinding status persistence".into(),
        })
    }

    async fn lookup_source_binding(
        &self,
        _binding: &SourceBindingRef,
    ) -> Result<Option<SourceBindingRecord>, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "SourceBinding persistence".into(),
        })
    }

    async fn list_source_bindings(
        &self,
        _context: &NodeContext,
    ) -> Result<Vec<SourceBindingRecord>, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "SourceBinding persistence".into(),
        })
    }

    async fn lookup_workflow(
        &self,
        _scope: &ProductScope,
        _definition_id: &str,
        _selector: VersionSelector,
    ) -> Result<Option<WorkflowRegistryRecord>, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "WorkflowRegistry persistence".into(),
        })
    }

    async fn lookup_workflow_for_start(
        &self,
        _scope: &ProductScope,
        _definition_id: &str,
        _selector: VersionSelector,
    ) -> Result<Option<WorkflowRegistryRecord>, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "workflow start lifecycle status".into(),
        })
    }

    async fn update_workflow_tag(
        &self,
        _scope: &ProductScope,
        _mutation: WorkflowTagMutation,
    ) -> Result<TagUpdate, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "workflow tag mutation".into(),
        })
    }

    async fn set_workflow_version_disabled(
        &self,
        _scope: &ProductScope,
        _mutation: WorkflowVersionMutation,
    ) -> Result<VersionDisableUpdate, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "workflow version lifecycle".into(),
        })
    }

    async fn workflow_tag_history(
        &self,
        _scope: &ProductScope,
        _workflow_id: &str,
        _tag: &str,
    ) -> Result<Vec<TagHistoryEntry>, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "workflow tag history".into(),
        })
    }

    async fn list_workflow_versions(
        &self,
        _scope: &ProductScope,
        _query: WorkflowVersionsQuery,
    ) -> Result<WorkflowVersionPage, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "workflow version listing".into(),
        })
    }

    async fn lookup_entity(
        &self,
        _scope: &ProductScope,
        _definition_id: &str,
        _selector: VersionSelector,
    ) -> Result<Option<EntityRegistryRecord>, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "EntityRegistry persistence".into(),
        })
    }
}

/// Idempotent control and migration receipt persistence.
#[async_trait]
pub trait ExecutionControlReceiptStore: Send + Sync {
    async fn lookup_control_receipt(
        &self,
        _command_id: &str,
    ) -> Result<Option<Vec<u8>>, CoreError> {
        Ok(None)
    }

    async fn claim_control_receipt(&self, _command_id: &str) -> Result<Option<Vec<u8>>, CoreError> {
        Ok(None)
    }

    async fn persist_control_receipt(
        &self,
        _command_id: &str,
        _receipt: &[u8],
    ) -> Result<(), CoreError> {
        Ok(())
    }

    async fn release_control_receipt_claim(&self, _command_id: &str) -> Result<(), CoreError> {
        Ok(())
    }

    async fn lookup_scoped_control_receipt(
        &self,
        _identity: &ControlReceiptIdentity,
    ) -> Result<Option<ControlReceiptRecord>, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "scoped ControlReceiptStore".into(),
        })
    }

    async fn claim_scoped_control_receipt(
        &self,
        _request: ControlReceiptClaimRequest,
    ) -> Result<ControlReceiptClaimOutcome, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "scoped ControlReceiptStore".into(),
        })
    }

    async fn renew_scoped_control_receipt_claim(
        &self,
        _claim: &ControlReceiptClaim,
        _lease_ms: u64,
    ) -> Result<Option<ControlReceiptClaim>, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "scoped ControlReceiptStore".into(),
        })
    }

    async fn persist_scoped_control_receipt(
        &self,
        _claim: &ControlReceiptClaim,
        _receipt: &[u8],
    ) -> Result<(), CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "scoped ControlReceiptStore".into(),
        })
    }

    async fn release_scoped_control_receipt_claim(
        &self,
        _claim: &ControlReceiptClaim,
    ) -> Result<(), CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "scoped ControlReceiptStore".into(),
        })
    }
}

/// Execution state, journal commits, and bounded execution reads.
#[async_trait]
pub trait ExecutionJournalStore: Send + Sync {
    fn capabilities(&self) -> PersistenceCapabilities {
        PersistenceCapabilities::default()
    }

    /// Returns process-local retained-payload accounting when the store owns it.
    fn retained_payload_usage(&self) -> Option<RetainedPayloadUsage> {
        None
    }

    /// Returns hints about executions that end in any process sharing this store, or `None` when
    /// the store has no such channel. The stream reconnects by itself and ends when the store
    /// closes.
    #[doc(hidden)]
    fn terminal_wakeups(&self) -> Option<BoxStream<'static, TerminalWakeup>> {
        None
    }

    /// Returns whether the retained view still has the supplied revision without cloning it.
    /// Stores that cannot perform this check cheaply should keep the default fallback.
    #[doc(hidden)]
    async fn view_revision_matches(
        &self,
        _context: &NodeContext,
        _execution: &ExecutionRef,
        _revision: i64,
    ) -> Result<bool, CoreError> {
        Ok(false)
    }

    async fn load(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Option<ExecutionView>, CoreError>;

    /// Loads only the execution facts a job delivery needs before and after handling the job.
    /// Stores that cannot read them without materializing the complete view should keep the
    /// default, which derives them from [`ExecutionJournalStore::load`].
    #[doc(hidden)]
    async fn load_delivery_view(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Option<ExecutionDeliveryView>, CoreError> {
        self.load(context, execution)
            .await?
            .as_ref()
            .map(ExecutionDeliveryView::from_view)
            .transpose()
    }

    async fn list_executions(
        &self,
        _context: &NodeContext,
        _workflow_id: Option<&str>,
        _statuses: &[String],
        _limit: usize,
    ) -> Result<Vec<ExecutionView>, CoreError> {
        Ok(Vec::new())
    }

    /// Scan every execution snapshot in stable pages for startup recovery.
    ///
    /// Concrete durable adapters should implement keyset pagination. The default preserves
    /// compatibility for in-memory/test stores that can return their complete set in one call.
    #[doc(hidden)]
    async fn list_execution_scan_page(
        &self,
        context: &NodeContext,
        after: Option<&ExecutionScanCursor>,
        limit: usize,
    ) -> Result<ExecutionScanPage, CoreError> {
        if limit == 0 {
            return Ok(ExecutionScanPage::default());
        }
        if limit > MAX_EXECUTION_SCAN_PAGE_SIZE {
            return Err(CoreError::InvalidCommand {
                reason: "execution scan page limit is invalid".into(),
            });
        }
        if after.is_some() {
            return Err(CoreError::AdapterNotConfigured {
                adapter: "paged execution recovery scan".into(),
            });
        }
        Ok(ExecutionScanPage {
            executions: self.list_executions(context, None, &[], usize::MAX).await?,
            next_cursor: None,
        })
    }

    /// List active direct children created by `WORKFLOW_CALL` in stable pages.
    ///
    /// Durable adapters should override this method with an indexed query. The default is a
    /// bounded compatibility path for stores whose execution listing is complete below 1,000
    /// active records; it fails closed when that bound is reached rather than silently skipping
    /// children during cancellation.
    #[doc(hidden)]
    async fn list_workflow_call_child_page(
        &self,
        context: &NodeContext,
        parent: &ExecutionRef,
        after: Option<&ExecutionScanCursor>,
        limit: usize,
    ) -> Result<ExecutionScanPage, CoreError> {
        if limit == 0 {
            return Ok(ExecutionScanPage::default());
        }
        if limit > MAX_EXECUTION_SCAN_PAGE_SIZE {
            return Err(CoreError::InvalidCommand {
                reason: "workflow-call child page limit is invalid".into(),
            });
        }
        parent.validate()?;
        let parent_depth = self
            .load(context, parent)
            .await?
            .map_or(0, |view| view.metadata.workflow_call_depth);
        let statuses = ["running", "pausing", "paused", "compensating"].map(str::to_owned);
        let executions = self.list_executions(context, None, &statuses, 1000).await?;
        if executions.len() == 1000 {
            return Err(CoreError::AdapterNotConfigured {
                adapter: "complete WORKFLOW_CALL child listing above 1,000 active executions"
                    .into(),
            });
        }
        let mut children = executions
            .into_iter()
            .filter(|view| {
                view.metadata.parent_execution.as_ref() == Some(parent)
                    && (view.metadata.invocation_id.starts_with("workflow-call:")
                        || view.metadata.workflow_call_depth > parent_depth)
                    && after.is_none_or(|cursor| {
                        (
                            view.execution.execution_id.as_str(),
                            view.execution.run_id.as_str(),
                        ) > (cursor.execution_id.as_str(), cursor.run_id.as_str())
                    })
            })
            .collect::<Vec<_>>();
        children.sort_by(|left, right| {
            (&left.execution.execution_id, &left.execution.run_id)
                .cmp(&(&right.execution.execution_id, &right.execution.run_id))
        });
        let has_more = children.len() > limit;
        children.truncate(limit);
        let next_cursor = if has_more {
            children.last().map(|last| ExecutionScanCursor {
                execution_id: last.execution.execution_id.to_string(),
                run_id: last.execution.run_id.to_string(),
            })
        } else {
            None
        };
        Ok(ExecutionScanPage {
            executions: children,
            next_cursor,
        })
    }

    #[doc(hidden)]
    async fn active_execution_pins_for_package(
        &self,
        _package_id: &str,
        _version: &str,
        _target_triple: &str,
        _artifact_digest: &str,
    ) -> Result<Vec<ExecutionRef>, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "active package pin query".into(),
        })
    }

    async fn open_waits(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Vec<OpenWait>, CoreError> {
        let Some(view) = self.load(context, execution).await? else {
            return Ok(Vec::new());
        };
        let subscriptions = StateKeys::subscriptions(view.state.get("subscriptions"));
        Ok(subscriptions
            .entries()
            .iter()
            .filter(|subscription| subscription.state.is_active())
            .filter_map(OpenWait::from_subscription)
            .collect())
    }

    async fn start(
        &self,
        context: &NodeContext,
        request: StartRequest,
    ) -> Result<InvocationReceipt, CoreError>;

    async fn commit(
        &self,
        context: &NodeContext,
        transition: NormalizedTransition<()>,
    ) -> Result<TransitionCommit, CoreError>;

    async fn commit_delta(
        &self,
        context: &NodeContext,
        delta: TransitionDelta,
        effects: Effects,
    ) -> Result<TransitionCommit, CoreError>;

    /// Returns whether [`Self::commit_delta_chain`] is implemented by this store.
    fn supports_delta_chain(&self) -> bool {
        false
    }

    /// Commits `chain` as one atomic unit: every delta applies in order, or none does.
    ///
    /// Each delta keeps its own revision, transition id, event, journal record, and effects, exactly as
    /// if it had been committed alone; only the store round trip is shared. A conflict or fencing
    /// failure of any delta rejects the whole chain and leaves the execution unchanged.
    ///
    /// # Errors
    ///
    /// Returns the error of the first delta that fails, or
    /// [`CoreError::AdapterNotConfigured`] when the store does not support chains.
    async fn commit_delta_chain(
        &self,
        _context: &NodeContext,
        _chain: Vec<ChainedTransition>,
    ) -> Result<Vec<TransitionCommit>, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "delta chain commit".into(),
        })
    }

    async fn commit_state_migration(
        &self,
        _context: &NodeContext,
        _delta: TransitionDelta,
        _effects: Effects,
    ) -> Result<TransitionCommit, CoreError> {
        Err(CoreError::MigrationUnsupported)
    }

    async fn lookup_migration_receipt_by_command(
        &self,
        _scope: &ProductScope,
        _execution: &ExecutionRef,
        _command_id: &str,
    ) -> Result<Option<MigrationReceiptRecord>, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "migration receipt persistence".into(),
        })
    }

    async fn get_migration_receipt(
        &self,
        _scope: &ProductScope,
        _migration_id: &str,
    ) -> Result<Option<MigrationReceiptRecord>, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "migration receipt persistence".into(),
        })
    }

    async fn last_successful_execution(
        &self,
        workflow_id: &str,
        from: DateTime<Utc>,
        until: DateTime<Utc>,
    ) -> Result<Option<SuccessfulExecutionRef>, CoreError>;

    async fn replay_events(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Vec<ExecutionEvent>, CoreError>;

    async fn replay_events_page(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        after_sequence: Option<u64>,
        limit: usize,
    ) -> Result<ExecutionEventPage, CoreError>;

    async fn commit_batch(
        &self,
        context: &NodeContext,
        transitions: Vec<NormalizedTransition<()>>,
    ) -> Vec<BatchCommitResult>;

    async fn pending_gate(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Option<PendingGate>, CoreError> {
        Ok(self
            .load(context, execution)
            .await?
            .and_then(|view| StateKeys::pending_gate(view.state.get("pending_gate"))))
    }
}

/// Logical serialized-payload usage reported by an execution store.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RetainedPayloadUsage {
    pub current_bytes: u64,
    pub limit_bytes: Option<u64>,
}

/// Execution facts a job delivery reads without cloning the retained history.
#[doc(hidden)]
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct ExecutionDeliveryView {
    pub status: WorkflowStatus,
    pub definition: Arc<WorkflowDocument>,
    pub deployment: Option<RolloutDecision>,
}

impl ExecutionDeliveryView {
    /// Captures the delivery facts of `view` after validating its incidents, as a complete load
    /// for delivery does.
    pub fn from_view(view: &ExecutionView) -> Result<Self, CoreError> {
        view.validate_incidents()?;
        Ok(Self {
            status: view.status,
            definition: Arc::clone(&view.definition),
            deployment: view.pins.deployment.clone(),
        })
    }

    /// Builds the delivery facts of `execution` from a store that read only these fields, with the
    /// same incident validation as [`ExecutionDeliveryView::from_view`].
    pub fn from_facts(
        execution: &ExecutionRef,
        status: WorkflowStatus,
        definition: Arc<WorkflowDocument>,
        deployment: Option<RolloutDecision>,
        incidents: &[Incident],
    ) -> Result<Self, CoreError> {
        Incident::validate_all(incidents, execution)?;
        Ok(Self {
            status,
            definition,
            deployment,
        })
    }
}

/// Fenced external execution, node claims, and pending-gate mutations.
#[async_trait]
pub trait ExecutionClaimsAndGatesStore: Send + Sync {
    async fn claim_external_execution(
        &self,
        _context: &NodeContext,
        _request: ExternalExecutionJournalRequest,
    ) -> Result<ExternalExecutionJournalClaimOutcome, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "ExternalExecutionJournal".into(),
        })
    }

    async fn complete_external_execution(
        &self,
        _context: &NodeContext,
        _claim: &ExternalExecutionJournalClaim,
        receipt: &[u8],
    ) -> Result<(), CoreError> {
        if receipt.is_empty() || receipt.len() > MAX_EXTERNAL_EXECUTION_RECEIPT_BYTES {
            return Err(CoreError::InvalidCommand {
                reason: "external execution receipt is outside the allowed size".into(),
            });
        }
        Err(CoreError::AdapterNotConfigured {
            adapter: "ExternalExecutionJournal".into(),
        })
    }

    async fn release_external_execution_claim(
        &self,
        _context: &NodeContext,
        _claim: &ExternalExecutionJournalClaim,
    ) -> Result<(), CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "ExternalExecutionJournal".into(),
        })
    }

    async fn claim(
        &self,
        context: &NodeContext,
        request: NodeClaimRequest,
    ) -> Result<Option<NodeClaim>, CoreError>;

    async fn renew_claim(
        &self,
        context: &NodeContext,
        request: NodeClaimRenewal,
    ) -> Result<Option<NodeClaim>, CoreError>;

    async fn release_claim(
        &self,
        context: &NodeContext,
        request: NodeClaimRelease,
    ) -> Result<(), CoreError>;

    async fn active_claims_for_execution(
        &self,
        _context: &NodeContext,
        _execution: &ExecutionRef,
        _now: DateTime<Utc>,
    ) -> Result<Vec<NodeClaim>, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "execution claim inspection".into(),
        })
    }

    async fn hold_pending_gate(
        &self,
        _context: &NodeContext,
        _request: PendingGateHoldRequest,
    ) -> Result<PendingGateReceipt, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "pending gate persistence".into(),
        })
    }

    async fn release_pending_gate(
        &self,
        _context: &NodeContext,
        _request: PendingGateReleaseRequest,
    ) -> Result<PendingGateReceipt, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "pending gate persistence".into(),
        })
    }
}

/// Durable admission and lifecycle of message updates.
#[async_trait]
pub trait ExecutionMessageUpdateStore: Send + Sync {
    /// Persists an idempotent update receipt under scope and in-flight limits.
    async fn admit_message_update(
        &self,
        _context: &NodeContext,
        _scope: &ProductScope,
        _request: UpdateRequest,
        _max_per_execution: u64,
        _max_per_scope: u64,
    ) -> Result<MessageUpdateAdmission, CoreError> {
        Err(CoreError::DurableAuthorityRequired)
    }

    /// Returns an existing receipt and its original admitted snapshot, if present.
    async fn lookup_message_update(
        &self,
        _scope: &ProductScope,
        _request: &UpdateRequest,
    ) -> Result<Option<MessageUpdateAdmission>, CoreError> {
        Err(CoreError::DurableAuthorityRequired)
    }

    /// Claims an accepted update for execution until the lease expires.
    async fn claim_message_update(
        &self,
        _context: &NodeContext,
        _scope: &ProductScope,
        _execution: &ExecutionRef,
        _update_id: &str,
        _lease: Duration,
    ) -> Result<bool, CoreError> {
        Err(CoreError::DurableAuthorityRequired)
    }

    /// Releases an update claim after a failed state commit so it can be retried.
    async fn release_message_update_claim(
        &self,
        _scope: &ProductScope,
        _execution: &ExecutionRef,
        _update_id: &str,
    ) -> Result<(), CoreError> {
        Err(CoreError::DurableAuthorityRequired)
    }

    /// Reads the durable status and result for an admitted update.
    async fn message_update_result(
        &self,
        _scope: &ProductScope,
        _execution: &ExecutionRef,
        _update_id: &str,
    ) -> Result<Option<UpdateResult>, CoreError> {
        Err(CoreError::DurableAuthorityRequired)
    }
}

/// Recoverable outbox and flow-control release operations.
#[async_trait]
pub trait ExecutionFlowControlStore: Send + Sync {
    /// Publishes pending effects from a store-owned outbox, returning the number published.
    ///
    /// Stores without a separate deliverable outbox relay return `Ok(0)`. Durable job delivery
    /// and flow-control release recovery may be owned by their respective stores instead.
    async fn sweep_outbox(&self, context: &NodeContext) -> Result<usize, CoreError>;

    fn supports_flow_control_release_recovery(&self) -> bool {
        false
    }

    async fn flow_control_release_stats(
        &self,
        _context: &NodeContext,
        _now: DateTime<Utc>,
    ) -> Result<FlowControlReleaseStats, CoreError> {
        Ok(FlowControlReleaseStats::default())
    }

    async fn claim_flow_control_releases(
        &self,
        _context: &NodeContext,
        _now: DateTime<Utc>,
        _limit: usize,
        _lease: Duration,
    ) -> Result<Vec<ReleaseFlowControl>, CoreError> {
        Ok(Vec::new())
    }

    async fn ack_flow_control_release(
        &self,
        _context: &NodeContext,
        _release: &ReleaseFlowControl,
    ) -> Result<(), CoreError> {
        Ok(())
    }

    async fn fail_flow_control_release(
        &self,
        _context: &NodeContext,
        _release: &ReleaseFlowControl,
        _now: DateTime<Utc>,
        _error: &str,
    ) -> Result<(), CoreError> {
        Ok(())
    }
}

/// Durable event ingress, wake, and delivery operations.
#[async_trait]
pub trait ExecutionEventIngressStore: Send + Sync {
    fn supports_event_delivery(&self) -> bool {
        false
    }

    fn supports_event_ingress(&self) -> bool {
        false
    }

    async fn validate_event_ingress(
        &self,
        _context: &NodeContext,
        _request: &EventIngressRequest,
    ) -> Result<(), CoreError> {
        Ok(())
    }

    async fn persist_event_ingress(
        &self,
        _context: &NodeContext,
        _request: EventIngressRequest,
        _now: DateTime<Utc>,
        _expires_at: DateTime<Utc>,
    ) -> Result<EventIngressPlan, CoreError> {
        Err(CoreError::Message {
            message: "store does not implement durable event ingress".into(),
        })
    }

    /// Atomically persists a signal receipt with its targeted event ingress and wakes.
    async fn persist_signal_ingress(
        &self,
        _context: &NodeContext,
        _request: SignalIngressRequest,
        _now: DateTime<Utc>,
        _expires_at: DateTime<Utc>,
    ) -> Result<SignalIngressPlan, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "durable signal ingress".into(),
        })
    }

    async fn register_event_ingress_wait(
        &self,
        _context: &NodeContext,
        _request: EventWaitRequest,
        _wait_id: &str,
        _now: DateTime<Utc>,
    ) -> Result<Vec<EventIngressWake>, CoreError> {
        Err(CoreError::Message {
            message: "store does not implement durable event ingress".into(),
        })
    }

    async fn lease_event_ingress_wakes(
        &self,
        _context: &NodeContext,
        _now: DateTime<Utc>,
        _lease_for: Duration,
        _limit: usize,
    ) -> Result<Vec<EventIngressWake>, CoreError> {
        Ok(Vec::new())
    }

    async fn settle_event_ingress_wake(
        &self,
        _context: &NodeContext,
        _delivery_id: &str,
    ) -> Result<(), CoreError> {
        Ok(())
    }

    async fn expire_event_ingress(
        &self,
        _context: &NodeContext,
        _now: DateTime<Utc>,
    ) -> Result<usize, CoreError> {
        Ok(0)
    }

    async fn enqueue_event_deliveries(
        &self,
        _context: &NodeContext,
        _deliveries: Vec<EventDelivery>,
    ) -> Result<(), CoreError> {
        Err(CoreError::Message {
            message: "store does not implement durable event delivery".into(),
        })
    }

    async fn lease_event_deliveries(
        &self,
        _context: &NodeContext,
        _now: DateTime<Utc>,
        _lease_for: Duration,
        _limit: usize,
    ) -> Result<Vec<EventDelivery>, CoreError> {
        Ok(Vec::new())
    }

    async fn settle_event_delivery(
        &self,
        _context: &NodeContext,
        _delivery: EventDelivery,
    ) -> Result<(), CoreError> {
        Ok(())
    }

    async fn dead_lettered_events(
        &self,
        _context: &NodeContext,
    ) -> Result<Vec<EventDelivery>, CoreError> {
        Ok(Vec::new())
    }
}

/// Retention metadata, journal compaction, and execution purge.
#[async_trait]
pub trait ExecutionRetentionStore: Send + Sync {
    async fn retention_marks(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Option<RetentionMarks>, CoreError>;

    async fn compact_journal(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        safe_point: &SafePoint,
    ) -> Result<usize, CoreError>;

    async fn purge_execution(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        scope: PurgeScope,
    ) -> Result<PurgeReport, CoreError>;
}

/// Aggregate durable execution-store contract retained for existing consumers.
///
/// Implementations provide the role traits that match their transaction and consumer
/// boundaries. The aggregate preserves the object-safe store handle used by consumers that need
/// more than one persistence role.
pub trait ExecutionStore:
    Send
    + Sync
    + ExecutionWorkflowRegistryStore
    + ExecutionControlReceiptStore
    + ExecutionJournalStore
    + ExecutionClaimsAndGatesStore
    + ExecutionMessageUpdateStore
    + ExecutionFlowControlStore
    + ExecutionEventIngressStore
    + ExecutionRetentionStore
{
}

impl<T> ExecutionStore for T where
    T: Send
        + Sync
        + ExecutionWorkflowRegistryStore
        + ExecutionControlReceiptStore
        + ExecutionJournalStore
        + ExecutionClaimsAndGatesStore
        + ExecutionMessageUpdateStore
        + ExecutionFlowControlStore
        + ExecutionEventIngressStore
        + ExecutionRetentionStore
{
}
