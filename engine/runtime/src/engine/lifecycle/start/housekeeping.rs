//! Event delivery, ingress recovery, and outbox maintenance operations.

use crate::contracts::ports::EventDeliveryStatus;
use crate::contracts::ports::{DurableOutboxKind, QueueObservationPort, QueueState};
use crate::contracts::telemetry::{GuardedSink, SinkKind};
use crate::engine::{BTreeSet, CoreError, Duration, Engine, NodeContext};
use crate::telemetry::Metrics;

impl Engine {
    pub async fn recover_event_ingress(&self, context: &NodeContext) -> Result<usize, CoreError> {
        let durable = self.durable_ports()?;
        if let Some(ingress) = durable.event_ingress() {
            ingress.recover(context).await
        } else {
            Ok(0)
        }
    }

    pub async fn sweep_outbox(&self, context: &NodeContext) -> Result<usize, CoreError> {
        self.store.sweep_outbox(context).await
    }

    pub async fn observe_durable_backlog(&self, context: &NodeContext) -> Result<(), CoreError> {
        let Some(observation) = self.ports.queue_observation.as_deref() else {
            return Ok(());
        };
        Metrics::host_backlog_warn_threshold(
            self.ports.limits.backlog_warn_after_ms as f64 / 1_000.0,
        );
        self.apply_backlog_observation(observation, context)
            .await
            .inspect_err(|_| Metrics::durable_backlog_observation_failed())
    }

    async fn apply_backlog_observation(
        &self,
        observation: &dyn QueueObservationPort,
        context: &NodeContext,
    ) -> Result<(), CoreError> {
        let snapshot = observation.observe_queue(context, "internal-jobs").await?;
        let queue_depth = snapshot
            .states
            .iter()
            .map(|state| state.depth)
            .fold(0_u64, u64::saturating_add);
        let queue_oldest_age_seconds = snapshot
            .states
            .iter()
            .filter(|state| state.depth > 0)
            .filter_map(|state| state.oldest_age_seconds.value)
            .max()
            .unwrap_or_default();
        Metrics::worker_queue_depth(queue_depth);
        Metrics::worker_queue_oldest_age(queue_oldest_age_seconds as f64);
        if let Some(delayed) = snapshot
            .states
            .iter()
            .find(|state| state.state == QueueState::Delayed)
        {
            // An empty delayed queue is a healthy zero; an unmeasured age exports nothing.
            if delayed.depth == 0 {
                Metrics::queue_delayed_oldest_age(0.0);
            } else if let Some(age) = delayed.oldest_age_seconds.value {
                Metrics::queue_delayed_oldest_age(age as f64);
            }
        }
        let durable_outboxes = observation.observe_durable_outboxes(context).await?;
        let mut oldest = durable_outboxes
            .iter()
            .filter(|outbox| outbox.pending > 0)
            .filter_map(|outbox| {
                outbox
                    .oldest_age_seconds
                    .map(|age| (outbox.kind.as_str(), age))
            })
            .max_by_key(|(_, age)| *age);
        if oldest.is_none() {
            oldest = snapshot
                .states
                .iter()
                .find(|state| state.state == QueueState::Delayed && state.depth > 0)
                .and_then(|state| state.oldest_age_seconds.value)
                .map(|seconds| (DurableOutboxKind::Job.as_str(), seconds));
        }
        let (outbox_kind, oldest_age_seconds) = oldest
            .map(|(kind, age)| (kind, Some(age.saturating_mul(1_000))))
            .unwrap_or((DurableOutboxKind::Job.as_str(), None));
        for outbox in durable_outboxes {
            Metrics::durable_outbox_observed(
                outbox.kind.as_str(),
                outbox.pending,
                outbox.oldest_age_seconds.unwrap_or_default(),
            );
        }
        self.admission_gate().observe_outbox_backlog(
            outbox_kind,
            oldest_age_seconds,
            self.ports.limits.backlog_warn_after_ms,
            self.ports.limits.backlog_pause_admission_after_ms,
        )?;
        Ok(())
    }

    pub async fn dispatch_event_deliveries(
        &self,
        context: &NodeContext,
        limit: usize,
    ) -> Result<usize, CoreError> {
        if !self.store.supports_event_delivery() {
            return Ok(0);
        }
        let telemetry = self.telemetry_ports()?;
        let Some(sink) = telemetry.event_sink() else {
            return Ok(0);
        };
        let durable = self.durable_ports()?;
        let policy = durable.event_delivery();
        let now = self.clock.now();
        let leased = self
            .store
            .lease_event_deliveries(context, now, Duration::from_millis(policy.lease_ms), limit)
            .await?;

        let mut delivered = 0usize;
        for mut delivery in leased {
            let emitted = GuardedSink::emit(
                SinkKind::Events,
                telemetry.sink_timeout(),
                sink.emit(context, delivery.event.clone()),
            )
            .await;
            if emitted {
                delivery.status = EventDeliveryStatus::Delivered;
                delivery.leased_until = None;
                delivery.last_error = None;
                Metrics::runtime_event_delivered("succeeded");
                delivered += 1;
            } else {
                delivery.last_error = Some("telemetry sink failed".into());
                delivery.leased_until = None;
                if policy.exhausted(delivery.attempt) {
                    delivery.status = EventDeliveryStatus::DeadLettered;
                    delivery.next_attempt_at = None;
                    Metrics::runtime_event_delivered("dead_lettered");
                } else {
                    delivery.status = EventDeliveryStatus::Pending;
                    delivery.next_attempt_at =
                        chrono::Duration::from_std(policy.backoff(delivery.attempt))
                            .ok()
                            .map(|backoff| now + backoff);
                    Metrics::runtime_event_delivered("retried");
                }
            }
            self.store.settle_event_delivery(context, delivery).await?;
        }
        Ok(delivered)
    }

    pub async fn sweep_unreferenced_blobs(
        &self,
        context: &NodeContext,
        live_hashes: &BTreeSet<String>,
        minimum_age: Duration,
    ) -> Result<usize, CoreError> {
        let Some(store) = self.execution_ports()?.blob_store() else {
            return Ok(0);
        };
        store
            .sweep_unreferenced(context, live_hashes, minimum_age)
            .await
    }
}
