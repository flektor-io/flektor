//! Queue control and event ingress contracts.

use crate::domain::context::{ExecutionRef, NodeContext};
use crate::domain::error::CoreError;
use crate::domain::node::{EventSubscription, SubscriptionKind, SubscriptionState};
use crate::domain::state::{Job, PendingGate, PendingGateScope};
use crate::durable_signals::{SignalReceipt, SignalRequest};
use crate::ports::ResourceLifecycle;
use crate::ports::execution::events::EventEnvelope;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::sleep as TimeSleep;

/// Maximum failed handler attempts persisted for one durable job delivery.
pub const MAX_JOB_DELIVERY_ATTEMPTS: u32 = 8;
/// Maximum number of jobs accepted in one durable receive call.
pub const MAX_JOB_DELIVERY_BATCH: usize = 1_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum PurgeScope {
    JournalOnly,
    ResultAndJournal,
    Everything,
}

impl PurgeScope {
    /// Returns the metric spelling for this purge scope.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::JournalOnly => "journalOnly",
            Self::ResultAndJournal => "resultAndJournal",
            Self::Everything => "everything",
        }
    }
}

/// Class of execution-owned obligation that a purge keeps because it is still live.
///
/// Purges report the class name only; payloads, identifiers, and counts stay out of
/// [`PurgeReport::retained`] so the report is safe to log and to cross a transport boundary.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RetainedObligation {
    PublishEventJobs,
    UndeliveredEventDeliveries,
    UnacknowledgedFlowControlReleases,
}

impl RetainedObligation {
    pub const ALL: [Self; 3] = [
        Self::PublishEventJobs,
        Self::UndeliveredEventDeliveries,
        Self::UnacknowledgedFlowControlReleases,
    ];

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PublishEventJobs => "publish_event_jobs",
            Self::UndeliveredEventDeliveries => "undelivered_event_deliveries",
            Self::UnacknowledgedFlowControlReleases => "unacknowledged_flow_control_releases",
        }
    }
}

/// Summary of one execution purge.
///
/// `retained` lists, in [`RetainedObligation::ALL`] order and without payloads, every obligation
/// class that the adapter kept because it must still drain after the purge.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PurgeReport {
    pub scope: PurgeScope,
    pub already_absent: bool,
    pub journal_events_removed: usize,
    pub snapshots_removed: usize,
    pub receipts_removed: usize,
    pub result_removed: bool,
    pub metadata_removed: bool,
    pub retained: Vec<String>,
}

impl PurgeReport {
    #[must_use]
    pub fn retained_classes<I>(obligations: I) -> Vec<String>
    where
        I: IntoIterator<Item = RetainedObligation>,
    {
        let mut classes = obligations.into_iter().collect::<Vec<_>>();
        classes.sort_unstable();
        classes.dedup();
        classes
            .into_iter()
            .map(|obligation| obligation.as_str().to_owned())
            .collect()
    }

    #[must_use]
    pub fn retains(&self, obligation: RetainedObligation) -> bool {
        self.retained
            .iter()
            .any(|class| class == obligation.as_str())
    }
}

/// Job returned by a consumer with the control handle for acknowledging it.
pub struct JobDelivery {
    /// Job payload claimed by the consumer.
    pub job: Job,
    /// Acknowledgement and retry operations for this delivery.
    pub control: Arc<dyn JobControl>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
/// Administrative action applied to a queued item.
pub enum QueueControlAction {
    /// Removes the queued item without executing it.
    Dequeue,
    /// Schedules the queued item to run at the supplied time.
    Reschedule {
        /// Time at which the queued job becomes eligible to run again.
        run_at: DateTime<Utc>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Idempotent request to change the state of a queued item.
pub struct QueueControlRequest {
    /// Identifier of the queued item.
    pub item_id: String,
    /// Revision the caller expects to update.
    pub expected_revision: i64,
    /// Human-readable reason for the administrative action.
    pub reason: String,
    /// Identity of the actor issuing the action.
    pub actor: String,
    /// Key used to deduplicate retries of this request.
    pub idempotency_key: String,
    /// Dequeue or reschedule operation to apply.
    pub action: QueueControlAction,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Acknowledgement returned after a queued-item control request.
pub struct QueueControlReceipt {
    /// Identifier of the controlled item.
    pub item_id: String,
    /// Revision produced by the action.
    pub revision: i64,
    /// Whether this request matched a previously completed idempotent request.
    pub duplicate: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingGateHoldRequest {
    pub execution: ExecutionRef,
    pub scope: PendingGateScope,
    pub gate_id: String,
    pub reason: String,
    pub expected_revision: u64,
    pub idempotency_key: String,
    pub now: DateTime<Utc>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingGateReleaseRequest {
    pub execution: ExecutionRef,
    pub scope: PendingGateScope,
    pub gate_id: String,
    pub expected_revision: u64,
    pub idempotency_key: String,
    pub now: DateTime<Utc>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingGateReceipt {
    pub gate: PendingGate,
    pub duplicate: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenWait {
    pub node: String,
    pub event: String,
    pub correlation: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<DateTime<Utc>>,
    pub state: SubscriptionState,
    pub registered_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventIngressScope {
    pub namespace: String,
    pub environment: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventIngressRequest {
    pub scope: EventIngressScope,
    pub event: EventEnvelope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_execution: Option<ExecutionRef>,
    /// With `target_execution`, addresses the event to one wait: stores then deliver it to that
    /// step whatever its correlation key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_node: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_identity: Option<SourceIngressIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_catalog_digest: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Signal admission and the targeted event that wakes its declared handler.
pub struct SignalIngressRequest {
    /// Signal identity and handler payload used by the control contract.
    pub signal: SignalRequest,
    /// Event ingress persisted in the same transaction as the signal receipt.
    pub ingress: EventIngressRequest,
}

impl SignalIngressRequest {
    /// Checks that the signal and event target the same execution and handler.
    pub fn validate(&self) -> Result<(), CoreError> {
        SignalRequest::validate_signal(&self.signal)?;
        if self.ingress.target_execution.as_ref() != Some(&self.signal.execution)
            || self.ingress.target_node != self.signal.handler_node
            || self.ingress.event.event_id.trim().is_empty()
            || self.ingress.source_identity.is_some()
        {
            return Err(CoreError::InvalidCommand {
                reason: "signal ingress target or event identity does not match the signal".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SourceIngressIdentity {
    pub source_id: String,
    pub partition_key: String,
    pub sequence: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventIngressWake {
    pub delivery_id: String,
    pub job: Job,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Durable signal receipt and the event wakes made eligible by the same commit.
pub struct SignalIngressPlan {
    /// Receipt returned to the control caller.
    pub receipt: SignalReceipt,
    /// Pending wakes that the runtime should enqueue and settle.
    #[serde(default)]
    pub wakes: Vec<EventIngressWake>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventIngressPlan {
    pub duplicate: bool,
    #[serde(default)]
    pub wakes: Vec<EventIngressWake>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventIngressReceipt {
    pub event_id: String,
    pub delivered_waits: u64,
    pub duplicate: bool,
}

impl OpenWait {
    pub fn from_subscription(subscription: &EventSubscription) -> Option<Self> {
        let SubscriptionKind::Event { event_name, .. } = &subscription.kind else {
            return None;
        };
        Some(Self {
            node: subscription.node.clone(),
            event: event_name.clone(),
            correlation: subscription
                .registration
                .get("correlationKey")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
            expires_at: subscription.expires_at,
            state: subscription.state,
            registered_at: subscription.registered_at,
        })
    }
}

#[async_trait]
/// Queue operations used by the runtime to enqueue, delay, and control jobs.
pub trait JobQueue: Send + Sync {
    /// Returns the provider lifecycle that the Host must manage with this queue.
    ///
    /// Queue providers with background work can use this hook so attaching the queue also starts
    /// and drains that work. Adapters without provider lifecycle work keep the default.
    fn lifecycle_resource(&self) -> Option<Arc<dyn ResourceLifecycle>> {
        None
    }

    /// Applies the Host's in-memory queue capacity when the provider supports it.
    fn set_capacity(&self, _capacity: usize) {}

    /// Applies the optional retained-payload admission bound when the queue owns that accounting.
    fn set_retained_payload_limit(&self, _limit: Option<usize>) {}

    /// Applies the maximum wait before execution-aware queue providers promote an older job.
    fn set_max_job_wait(&self, _max_wait: Duration) {}

    /// Enqueues a job for immediate delivery.
    async fn enqueue(&self, context: &NodeContext, job: Job) -> Result<(), CoreError>;

    /// Enqueues a job for delivery after the supplied delay.
    async fn enqueue_after(
        &self,
        context: &NodeContext,
        job: Job,
        delay: Duration,
    ) -> Result<(), CoreError>;

    /// Applies a revision-checked administrative action to a queued item.
    async fn control(
        &self,
        _context: &NodeContext,
        _request: QueueControlRequest,
    ) -> Result<QueueControlReceipt, CoreError> {
        Err(CoreError::Queue {
            reason: "queue control is not supported".into(),
        })
    }
}

#[async_trait]
/// Per-delivery acknowledgement and retry operations for a claimed job.
pub trait JobControl: Send + Sync {
    /// Acknowledges successful processing of the delivery.
    async fn ack(&self, context: &NodeContext) -> Result<(), CoreError>;

    /// Schedules another delivery attempt after a delay.
    async fn retry(
        &self,
        context: &NodeContext,
        error: &CoreError,
        delay: Duration,
    ) -> Result<(), CoreError>;
}

/// Receives bounded batches of durable jobs for worker execution.
#[async_trait]
pub trait JobConsumer: Send + Sync {
    /// Claims up to `limit` jobs from the queue.
    async fn receive_batch(
        &self,
        context: &NodeContext,
        limit: usize,
    ) -> Result<Vec<JobDelivery>, CoreError>;

    /// Waits briefly after an empty poll; notifying consumers can wake as soon as work arrives.
    /// Cancelling the context ends the wait early and returns the empty batch.
    async fn receive_batch_wait(
        &self,
        context: &NodeContext,
        limit: usize,
        wait: Duration,
    ) -> Result<Vec<JobDelivery>, CoreError> {
        let deliveries = self.receive_batch(context, limit).await?;
        if deliveries.is_empty() && !wait.is_zero() {
            context
                .cancellation
                .run_until_cancelled(TimeSleep(wait))
                .await;
        }
        Ok(deliveries)
    }

    /// Receives one durable job, failing if the queue is empty.
    async fn receive(&self, context: &NodeContext) -> Result<JobDelivery, CoreError> {
        let mut deliveries = self.receive_batch(context, 1).await?;
        deliveries.pop().ok_or_else(|| CoreError::Queue {
            reason: "consumer returned an empty batch".into(),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use async_trait::async_trait;
    use tokio::time::timeout as TimeTimeout;

    use crate::domain::context::NodeContext;
    use crate::domain::error::CoreError;
    use crate::ports::execution::queue::{
        JobConsumer, JobDelivery, PurgeReport, PurgeScope, RetainedObligation,
    };

    struct EmptyConsumer;

    #[async_trait]
    impl JobConsumer for EmptyConsumer {
        async fn receive_batch(
            &self,
            _context: &NodeContext,
            _limit: usize,
        ) -> Result<Vec<JobDelivery>, CoreError> {
            Ok(Vec::new())
        }
    }

    #[tokio::test]
    async fn cancelled_context_ends_the_default_idle_wait_with_an_empty_batch() {
        // Arrange
        let context = NodeContext::new();
        context.cancellation.cancel();

        // Act
        let deliveries = TimeTimeout(
            Duration::from_secs(5),
            EmptyConsumer.receive_batch_wait(&context, 1, Duration::from_secs(60)),
        )
        .await
        .expect("cancelled wait returns promptly")
        .expect("empty batch");

        // Assert
        assert!(deliveries.is_empty());
    }

    fn report(retained: Vec<String>) -> PurgeReport {
        PurgeReport {
            scope: PurgeScope::Everything,
            already_absent: false,
            journal_events_removed: 0,
            snapshots_removed: 0,
            receipts_removed: 0,
            result_removed: true,
            metadata_removed: true,
            retained,
        }
    }

    #[test]
    fn retained_classes_are_sorted_deduplicated_and_payload_free() {
        // Arrange
        let obligations = [
            RetainedObligation::UnacknowledgedFlowControlReleases,
            RetainedObligation::PublishEventJobs,
            RetainedObligation::UnacknowledgedFlowControlReleases,
        ];

        // Act
        let classes = PurgeReport::retained_classes(obligations);

        // Assert
        assert_eq!(
            classes,
            vec![
                "publish_event_jobs".to_owned(),
                "unacknowledged_flow_control_releases".to_owned(),
            ]
        );
    }

    #[test]
    fn a_report_answers_whether_it_retains_an_obligation_class() {
        // Arrange
        let report = report(PurgeReport::retained_classes([
            RetainedObligation::UndeliveredEventDeliveries,
        ]));

        // Act
        let retains_deliveries = report.retains(RetainedObligation::UndeliveredEventDeliveries);
        let retains_jobs = report.retains(RetainedObligation::PublishEventJobs);

        // Assert
        assert!(retains_deliveries);
        assert!(!retains_jobs);
    }

    #[test]
    fn every_obligation_class_has_a_distinct_snake_case_name() {
        // Act
        let names = RetainedObligation::ALL.map(RetainedObligation::as_str);

        // Assert
        assert_eq!(
            names,
            [
                "publish_event_jobs",
                "undelivered_event_deliveries",
                "unacknowledged_flow_control_releases",
            ]
        );
    }
}
