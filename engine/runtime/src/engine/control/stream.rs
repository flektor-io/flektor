//! Durable coordinator and window-worker jobs for the neutral stream control.

use crate::contracts::ports::{
    ARTIFACT_SCHEMA_VERSION, ARTIFACT_STREAM_PROVIDER_ID, ArtifactManifest, ArtifactPartition,
    ArtifactProducer, ArtifactRef, ArtifactScope, ArtifactStorePort, ArtifactWriteMetadata,
    EffectiveStreamLimits, SNAPSHOT_JSON_CONTENT_TYPE, SNAPSHOT_JSON_FORMAT,
    STREAM_MAX_CONFIGURATION_BYTES, STREAM_MAX_PAYLOAD_REFERENCE_BYTES, ScheduleRequest,
    StreamAckRequest, StreamDestinationCapabilities, StreamEndpoint, StreamFinalReceipt,
    StreamFinishRequest, StreamLimits, StreamMode, StreamPartitionAction,
    StreamPartitionControlRequest, StreamPauseRequest, StreamProviderError,
    StreamProviderErrorClass, StreamReadRequest, StreamReadResult, StreamReceipt,
    StreamSourceCapabilities, StreamSourceCapabilitiesRequest, StreamWindow, StreamWriteRequest,
};
use crate::domain::context::{InvocationId, TransitionId};
use crate::domain::node::WakeReason;
use crate::domain::state::{
    JobNodeRef, StreamDelivery, StreamPartitionCheckpoint, StreamRunPhase, StreamRunState,
    StreamWindowState, StreamWindowStatus,
};
use crate::domain::utils::JsonMap;
use crate::engine::core::{RuntimeJobExt, apply_node_statuses, clear_claim};
use crate::engine::{
    CoreError, Engine, EventKind, EventSubscription, ExecutionView, Job, JobKind,
    NORMALIZED_SCHEMA_VERSION, NodeContext, NodeDefinition, NodeStatus, STATE_CLAIMS,
    STATE_SUBSCRIPTIONS, StateKeys, SubscriptionKind, SubscriptionState, TxnMutation, TxnOutcome,
    WakePayload, WorkflowStatus, WriteMode, put_subscriptions,
};
use crate::execute;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap as CollectionsBTreeMap;
use std::future::Future as FutureFuture;
use std::time::Duration as TimeDuration;
use tokio::time::timeout as TimeTimeout;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct StreamConfiguration {
    schema_version: u16,
    mode: StreamMode,
    source: StreamEndpoint,
    destination: StreamEndpoint,
    limits: StreamLimits,
    #[serde(default)]
    body: Vec<Value>,
}

#[derive(Clone, Debug)]
struct IndexedStreamManifestEntry {
    delivery_id: String,
    expected_window: Value,
    expected_output_reference: Option<String>,
    expected_receipt: Option<Value>,
    reference: String,
}

struct StreamWindowWakeSchedule<'a> {
    claimed: &'a ExecutionView,
    run: &'a StreamRunState,
    delivery_id: &'a str,
    attempt: u32,
    delay_ms: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PendingWindowView<'a> {
    #[serde(borrow)]
    partition_id: &'a str,
    sequence: u64,
    #[serde(borrow)]
    cursor_after: &'a str,
}

impl Engine {
    pub(crate) async fn persist_stream_start(
        &self,
        context: &NodeContext,
        job: &Job,
        control_id: String,
        parent_node: String,
        configuration: Value,
    ) -> Result<(), CoreError> {
        let configuration: StreamConfiguration = StreamConfiguration::deserialize(&configuration)
            .map_err(|_| CoreError::InvalidCommand {
            reason: "invalid stream configuration".into(),
        })?;
        if configuration.schema_version != 1
            || control_id.trim().is_empty()
            || parent_node.trim().is_empty()
            || configuration.body.len() > 64
            || serde_json::to_vec(&configuration)
                .map_or(true, |value| value.len() > STREAM_MAX_CONFIGURATION_BYTES)
        {
            return Err(CoreError::InvalidCommand {
                reason: "invalid stream control identity or configuration".into(),
            });
        }
        configuration.source.validate()?;
        configuration.destination.validate()?;
        configuration.limits.validate()?;
        if configuration.destination.provider == ARTIFACT_STREAM_PROVIDER_ID
            && self.ports.artifact_store.is_none()
        {
            return Err(CoreError::AdapterNotConfigured {
                adapter: "ArtifactStorePort for stream manifest indexing".into(),
            });
        }

        let source =
            self.ports
                .stream_source
                .as_deref()
                .ok_or_else(|| CoreError::AdapterNotConfigured {
                    adapter: "StreamSourcePort".into(),
                })?;
        let destination = self.ports.stream_destination.as_deref().ok_or_else(|| {
            CoreError::AdapterNotConfigured {
                adapter: "StreamDestinationPort".into(),
            }
        })?;
        let mut effective_limits = self.ports.stream_limits.resolve(&configuration.limits)?;
        let resolved_limits = StreamLimits {
            schema_version: 1,
            max_window_bytes: effective_limits.max_window_bytes,
            max_records_per_window: effective_limits.max_records_per_window,
            max_partitions: effective_limits.max_partitions,
            max_in_flight_bytes: effective_limits.max_in_flight_bytes,
            max_in_flight_windows: effective_limits.max_in_flight_windows,
            max_concurrency: effective_limits.max_concurrency,
            max_source_rate_per_second: effective_limits.max_source_rate_per_second,
            max_destination_rate_per_second: effective_limits.max_destination_rate_per_second,
            max_retries: effective_limits.max_retries,
            deadline_ms: effective_limits.deadline_ms,
        };
        let request = StreamSourceCapabilitiesRequest {
            schema_version: 1,
            endpoint: configuration.source.clone(),
            mode: configuration.mode,
            limits: resolved_limits,
        };
        let source_capabilities =
            source
                .preflight(context, request.clone())
                .await
                .map_err(|error| CoreError::Message {
                    message: error.to_string(),
                })?;
        source_capabilities.validate(configuration.mode)?;
        let destination_capabilities = destination
            .preflight(
                context,
                StreamSourceCapabilitiesRequest {
                    endpoint: configuration.destination.clone(),
                    ..request
                },
            )
            .await
            .map_err(|error| CoreError::Message {
                message: error.to_string(),
            })?;
        destination_capabilities.validate(configuration.mode)?;
        resolve_provider_limits(
            &mut effective_limits,
            &source_capabilities,
            &destination_capabilities,
        )?;

        let effective_value =
            serde_json::to_value(&effective_limits).map_err(|_| CoreError::InvalidCommand {
                reason: "invalid effective stream limits".into(),
            })?;
        let configuration_value =
            serde_json::to_value(&configuration).map_err(|_| CoreError::InvalidCommand {
                reason: "invalid stream configuration".into(),
            })?;
        let result = self
            .commit_with_lane(context, &job.execution, |current| {
                let job = job.clone();
                let control_id = control_id.clone();
                let parent_node = parent_node.clone();
                let configuration_value = configuration_value.clone();
                let effective_value = effective_value.clone();
                let mode = configuration.mode;
                async move {
                    if !job.is_current_in(&current) {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: (),
                        });
                    }
                    if let Some(existing) = current.control.stream_runs.get(&control_id) {
                        if existing.configuration != configuration_value {
                            return Err(CoreError::ExecutionConflict);
                        }
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: (),
                        });
                    }
                    if current.status != WorkflowStatus::Running {
                        return Err(CoreError::InvalidCommand {
                            reason: "stream control requires an active durable execution".into(),
                        });
                    }
                    let now = current.metadata.now.ok_or_else(|| {
                        CoreError::MissingTransitionTimestamp {
                            node: job.node.id.to_string(),
                            field: "now".into(),
                        }
                    })?;
                    let parent_invocation_id = job.invocation_id.to_string();
                    let parent_definition = current
                        .definition
                        .nodes
                        .iter()
                        .find(|node| node.id == parent_node)
                        .cloned()
                        .unwrap_or_else(|| job.node.as_node_def());
                    let mut next = current.clone();
                    let mut statuses = StateKeys::status_map(&current.nodes);
                    statuses.insert(parent_node.clone(), NodeStatus::Waiting);
                    next.state = StateKeys::state_map_preserving(&current.state, &statuses).into();
                    apply_node_statuses(&mut next, &statuses);
                    next.state.insert(
                        STATE_CLAIMS.into(),
                        clear_claim(current.state.get(STATE_CLAIMS), &job.invocation_id),
                    );
                    if let Some(node) = next.nodes.get_mut(&parent_node) {
                        node.status = NodeStatus::Waiting;
                    }
                    next.control.stream_runs.insert(
                        control_id.clone(),
                        StreamRunState {
                            control_id: control_id.clone(),
                            parent_node: parent_node.clone(),
                            parent_invocation_id,
                            configuration: configuration_value,
                            effective_limits: effective_value,
                            phase: match mode {
                                StreamMode::Finite | StreamMode::Continuous => {
                                    StreamRunPhase::Active
                                }
                            },
                            ..StreamRunState::default()
                        },
                    );
                    let registration = json!({
                        "kind": "control",
                        "controlId": control_id,
                        "registrationKey": job.registration_key(),
                    });
                    let mut subscriptions =
                        StateKeys::subscriptions(current.state.get(STATE_SUBSCRIPTIONS));
                    subscriptions.register(EventSubscription {
                        node: parent_node.clone(),
                        invocation_id: job.invocation_id.to_string(),
                        kind: SubscriptionKind::Control {
                            control_id: control_id.clone(),
                        },
                        registered_at: now,
                        expires_at: None,
                        state: SubscriptionState::Pending,
                        registration: SubscriptionKind::cancellable_registration(&registration),
                        requested_wake: None,
                    });
                    put_subscriptions(&mut next.state, &subscriptions);
                    let coordinator = stream_job(
                        &current,
                        &parent_definition,
                        &control_id,
                        &job.invocation_id,
                        "coordinator",
                        JobKind::StreamCoordinator {
                            control_id: control_id.clone(),
                        },
                        now,
                    )?;
                    next.status = WorkflowStatus::Running;
                    next.revision = current.revision + 1;
                    Ok(TxnOutcome::commit(TxnMutation {
                        expected_revision: current.revision,
                        snapshot: next,
                        jobs: vec![coordinator],
                        write: WriteMode::SaveAndEnqueue,
                        state_mutation: None,
                        value: (),
                    }))
                }
            })
            .await?;
        if result.committed {
            self.emit_event_for_view(
                context,
                &result.snapshot,
                Some(&parent_node),
                EventKind::NodeWaiting,
                JsonMap::new(),
            )
            .await;
        }
        self.release_job_claim(context, job).await
    }

    pub(crate) async fn handle_stream_coordinator(
        &self,
        context: &NodeContext,
        job: Job,
    ) -> Result<(), CoreError> {
        let JobKind::StreamCoordinator { control_id } = job.kind.clone() else {
            return Err(CoreError::InvalidCommand {
                reason: "non-stream coordinator job dispatched to stream runner".into(),
            });
        };
        let Some(claimed) = self.claim(context, &job).await? else {
            return Ok(());
        };
        let Some(run) = claimed.control.stream_runs.get(&control_id).cloned() else {
            return self.release_job_claim(context, &job).await;
        };
        let result = if claimed.control.pause_requested
            || matches!(
                claimed.status,
                WorkflowStatus::Paused | WorkflowStatus::Pausing
            )
            || run.pause_requested
            || run.cancel_requested
            || !matches!(
                run.phase,
                StreamRunPhase::Active | StreamRunPhase::Draining | StreamRunPhase::Finishing
            ) {
            Ok(())
        } else {
            self.drive_stream_coordinator(context, &job, &claimed, &run)
                .await
        };
        self.release_claim_result(context, &job, result).await
    }

    pub(crate) async fn handle_stream_window(
        &self,
        context: &NodeContext,
        job: Job,
    ) -> Result<(), CoreError> {
        let JobKind::StreamWindow {
            control_id,
            delivery_id,
        } = job.kind.clone()
        else {
            return Err(CoreError::InvalidCommand {
                reason: "non-stream window job dispatched to stream runner".into(),
            });
        };
        let Some(claimed) = self.claim(context, &job).await? else {
            return Ok(());
        };
        let Some(run) = claimed.control.stream_runs.get(&control_id).cloned() else {
            return self.release_job_claim(context, &job).await;
        };
        let result = if claimed.control.pause_requested
            || matches!(
                claimed.status,
                WorkflowStatus::Paused | WorkflowStatus::Pausing
            )
            || run.pause_requested
            || run.cancel_requested
        {
            Ok(())
        } else {
            self.process_stream_window(context, &job, &claimed, &run, &delivery_id)
                .await
        };
        self.release_claim_result(context, &job, result).await
    }

    pub(crate) async fn handle_stream_wake(
        &self,
        context: &NodeContext,
        job: Job,
        claimed: &ExecutionView,
        control_id: &str,
        payload: &WakePayload,
    ) -> Result<(), CoreError> {
        let delivery_id = payload
            .stream_delivery
            .as_ref()
            .map(|delivery| delivery.delivery_id.as_str())
            .or_else(|| {
                payload
                    .event
                    .get("streamDeliveryId")
                    .and_then(Value::as_str)
            });
        let poll_generation = payload
            .event
            .get("streamPollGeneration")
            .and_then(Value::as_u64);
        let retry_attempt = payload
            .stream_delivery
            .as_ref()
            .map(|delivery| delivery.retry_attempt)
            .or_else(|| {
                payload
                    .event
                    .get("streamRetryAttempt")
                    .and_then(Value::as_u64)
                    .and_then(|attempt| u32::try_from(attempt).ok())
            });
        let Some(_run) = claimed.control.stream_runs.get(control_id) else {
            return self.release_job_claim(context, &job).await;
        };
        let now = self.clock.now();
        let control_id = control_id.to_owned();
        let delivery_id = delivery_id.map(str::to_owned);
        let result = self
            .commit_with_lane(context, &job.execution, |current| {
                let wake_job = job.clone();
                let control_id = control_id.clone();
                let delivery_id = delivery_id.clone();
                async move {
                    if !wake_job.is_current_in(&current) {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: (),
                        });
                    }
                    let Some(stream_run) = current.control.stream_runs.get(&control_id) else {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: (),
                        });
                    };
                    let queued = if let Some(delivery_id) = delivery_id {
                        let Some(window) = stream_run.pending_windows.get(&delivery_id) else {
                            return Ok(TxnOutcome::Noop {
                                snapshot: Box::new(current),
                                value: (),
                            });
                        };
                        if retry_attempt.is_some_and(|attempt| attempt != window.attempts) {
                            return Ok(TxnOutcome::Noop {
                                snapshot: Box::new(current),
                                value: (),
                            });
                        }
                        window_job(&current, stream_run, &delivery_id, now)?
                    } else {
                        if poll_generation
                            .is_some_and(|generation| generation != stream_run.poll_generation)
                        {
                            return Ok(TxnOutcome::Noop {
                                snapshot: Box::new(current),
                                value: (),
                            });
                        }
                        coordinator_job(
                            &current,
                            stream_run,
                            current.metadata.now.unwrap_or(now),
                            &format!("wake:{}", wake_job.invocation_id),
                        )?
                    };
                    let mut next = current.clone();
                    next.revision = current.revision + 1;
                    Ok(TxnOutcome::commit(TxnMutation {
                        expected_revision: current.revision,
                        snapshot: next,
                        jobs: vec![queued],
                        write: WriteMode::SaveAndEnqueue,
                        state_mutation: None,
                        value: (),
                    }))
                }
            })
            .await;
        self.release_claim_result(context, &job, result.map(|_| ()))
            .await
    }

    async fn drive_stream_coordinator(
        &self,
        context: &NodeContext,
        job: &Job,
        claimed: &ExecutionView,
        run: &StreamRunState,
    ) -> Result<(), CoreError> {
        let configuration = parse_stream_configuration(&run.configuration)?;
        let effective = parse_effective_limits(&run.effective_limits)?;
        let source =
            self.ports
                .stream_source
                .as_deref()
                .ok_or_else(|| CoreError::AdapterNotConfigured {
                    adapter: "StreamSourcePort".into(),
                })?;
        let now = self.clock.now();
        let provider_context = stream_context(context, job, claimed, now);

        let mut coordinator_view = claimed.clone();
        let mut coordinator_run = run.clone();
        if configuration.destination.provider == ARTIFACT_STREAM_PROVIDER_ID {
            let latest = self
                .persist_stream_manifest_entries(
                    context,
                    job,
                    claimed,
                    run,
                    &configuration,
                    &contiguous_acknowledgements(run)?,
                )
                .await?;
            let Some(latest) = latest else {
                return Ok(());
            };
            coordinator_run = latest
                .control
                .stream_runs
                .get(&run.control_id)
                .cloned()
                .ok_or(CoreError::ExecutionNotFound)?;
            coordinator_view = latest;
        }

        let acknowledgements = contiguous_acknowledgements(&coordinator_run)?;
        if !acknowledgements.is_empty() {
            if configuration.destination.provider == ARTIFACT_STREAM_PROVIDER_ID
                && !manifest_covers_acknowledgements(&coordinator_run, &acknowledgements)
            {
                return Ok(());
            }
            let ack_context = stream_context(context, job, &coordinator_view, now);
            for acknowledgement in &acknowledgements {
                let request = StreamAckRequest {
                    schema_version: 1,
                    endpoint: configuration.source.clone(),
                    partition_id: acknowledgement.partition_id.clone(),
                    through_sequence: acknowledgement.through_sequence,
                    cursor_after: acknowledgement.cursor_after.clone(),
                };
                self.with_stream_deadline(
                    effective.deadline_ms,
                    source.acknowledge(&ack_context, request),
                )
                .await
                .map_err(provider_result_error)?;
            }
            return self
                .persist_stream_acknowledgements(
                    context,
                    job,
                    &coordinator_view,
                    &coordinator_run,
                    &acknowledgements,
                )
                .await;
        }

        let active_windows = active_stream_windows(run)?;
        if configuration.mode == StreamMode::Finite && run.source_eof && active_windows == 0 {
            if run
                .pending_windows
                .values()
                .any(|window| window.status == StreamWindowStatus::Failed)
            {
                return self
                    .finish_stream_with_error(context, job, claimed, run, "STREAM_PARTITION_FAILED")
                    .await;
            }
            return self
                .finish_finite_stream(
                    context,
                    job,
                    claimed,
                    run,
                    &configuration,
                    effective.deadline_ms,
                )
                .await;
        }

        if self
            .dispatch_pending_stream_windows(context, job, run, &effective)
            .await?
        {
            return Ok(());
        }

        let (in_flight_windows, in_flight_bytes) = stream_credits(run)?;
        let has_credits = in_flight_windows < effective.max_in_flight_windows
            && in_flight_bytes
                .checked_add(effective.max_window_bytes)
                .is_some_and(|total| total <= effective.max_in_flight_bytes)
            && available_stream_window_slots(run, effective.max_concurrency) > 0;
        if !has_credits {
            if configuration.mode == StreamMode::Continuous && !run.source_paused {
                self.pause_stream_source(context, job, claimed, run, &configuration, true)
                    .await?;
            }
            return Ok(());
        }

        if run.source_paused {
            self.pause_stream_source(context, job, claimed, run, &configuration, false)
                .await?;
            return Ok(());
        }

        let request_id = stable_stream_key(
            &run.control_id,
            "read",
            run.source_cursor.as_deref().unwrap_or("start"),
        );
        let read_admission = self.start_stream_source_read(context, job, run).await?;
        if read_admission.attempt == 0 {
            if let Some(delay_ms) = read_admission.retry_after_ms {
                self.schedule_stream_poll(context, job, claimed, run, delay_ms, false)
                    .await?;
            }
            return Ok(());
        }
        let request = StreamReadRequest {
            schema_version: 1,
            endpoint: configuration.source.clone(),
            cursor: run.source_cursor.clone(),
            request_id,
            max_bytes: effective.max_window_bytes,
            max_records: effective.max_records_per_window,
        };
        let read = self
            .with_stream_deadline(
                effective.deadline_ms,
                source.read_window(&provider_context, request),
            )
            .await;
        let read = match read {
            Ok(read) => read,
            Err(error) => {
                error.validate()?;
                if error.class == StreamProviderErrorClass::Permanent {
                    return self
                        .finish_stream_with_error(context, job, claimed, run, &error.code)
                        .await;
                }
                if read_admission.attempt <= effective.max_retries {
                    let delay_ms = error.retry_after_ms.unwrap_or_else(|| {
                        100u64
                            .saturating_mul(
                                1u64.checked_shl(read_admission.attempt.saturating_sub(1).min(8))
                                    .unwrap_or(1),
                            )
                            .min(30_000)
                    });
                    return self
                        .schedule_stream_poll(context, job, claimed, run, delay_ms, false)
                        .await;
                }
                return self
                    .finish_stream_with_error(context, job, claimed, run, &error.code)
                    .await;
            }
        };
        if read.validate(&effective).is_err() {
            return self
                .finish_stream_with_error(context, job, claimed, run, "INVALID_SOURCE_RESULT")
                .await;
        }
        match read {
            StreamReadResult::Window {
                window,
                source_cursor_after,
            } => {
                self.persist_stream_window_read(
                    context,
                    job,
                    claimed,
                    run,
                    window,
                    source_cursor_after,
                )
                .await
            }
            StreamReadResult::EndOfStream if configuration.mode == StreamMode::Finite => {
                self.persist_stream_eof(context, job, claimed, run).await
            }
            StreamReadResult::EndOfStream => {
                self.schedule_stream_poll(context, job, claimed, run, 1_000, true)
                    .await
            }
            StreamReadResult::Idle { retry_after_ms } => {
                self.schedule_stream_poll(context, job, claimed, run, retry_after_ms, true)
                    .await
            }
        }
    }

    async fn dispatch_pending_stream_windows(
        &self,
        context: &NodeContext,
        job: &Job,
        run: &StreamRunState,
        effective: &EffectiveStreamLimits,
    ) -> Result<bool, CoreError> {
        let now = self.clock.now();
        let available = available_stream_window_slots(run, effective.max_concurrency);
        if available == 0 {
            return Ok(false);
        }
        let delivery_ids = run
            .pending_windows
            .iter()
            .filter(|(_, window)| {
                window.status == StreamWindowStatus::Pending
                    && window.retry_at.is_none_or(|retry_at| retry_at <= now)
            })
            .take(available)
            .map(|(delivery_id, _)| delivery_id.clone())
            .collect::<Vec<_>>();
        if delivery_ids.is_empty() {
            return Ok(false);
        }
        let control_id = run.control_id.clone();
        let parent_invocation_id = run.parent_invocation_id.clone();
        let result = self
            .commit_with_lane(context, &job.execution, |current| {
                let control_id = control_id.clone();
                let delivery_ids = delivery_ids.clone();
                let parent_invocation_id = parent_invocation_id.clone();
                async move {
                    if current.control.pause_requested || current.status != WorkflowStatus::Running
                    {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: (),
                        });
                    }
                    let Some(stream_run) = current.control.stream_runs.get(&control_id) else {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: (),
                        });
                    };
                    if stream_run.parent_invocation_id != parent_invocation_id
                        || stream_run.pause_requested
                        || stream_run.cancel_requested
                    {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: (),
                        });
                    }
                    let running = stream_run
                        .pending_windows
                        .values()
                        .filter(|window| window.status == StreamWindowStatus::Running)
                        .count();
                    let slots = usize::from(effective.max_concurrency).saturating_sub(running);
                    let jobs = delivery_ids
                        .iter()
                        .filter(|delivery_id| {
                            stream_run
                                .pending_windows
                                .get(*delivery_id)
                                .is_some_and(|window| {
                                    window.status == StreamWindowStatus::Pending
                                        && window.retry_at.is_none_or(|retry_at| retry_at <= now)
                                })
                        })
                        .take(slots)
                        .map(|delivery_id| window_job(&current, stream_run, delivery_id, now))
                        .collect::<Result<Vec<_>, CoreError>>()?;
                    if jobs.is_empty() {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: (),
                        });
                    }
                    let mut next = current.clone();
                    next.revision = current.revision + 1;
                    Ok(TxnOutcome::commit(TxnMutation {
                        expected_revision: current.revision,
                        snapshot: next,
                        jobs,
                        write: WriteMode::SaveAndEnqueue,
                        state_mutation: None,
                        value: (),
                    }))
                }
            })
            .await?;
        Ok(result.committed)
    }

    async fn start_stream_source_read(
        &self,
        context: &NodeContext,
        job: &Job,
        run: &StreamRunState,
    ) -> Result<StreamRateAdmission, CoreError> {
        let control_id = run.control_id.clone();
        let job = job.clone();
        let now = self.clock.now();
        let result = self
            .commit_with_lane(context, &job.execution, |current| {
                let control_id = control_id.clone();
                let job = job.clone();
                async move {
                    if !job.is_current_in(&current) || current.control.pause_requested {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: StreamRateAdmission::not_started(),
                        });
                    }
                    let Some(mut stream_run) =
                        current.control.stream_runs.get(&control_id).cloned()
                    else {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: StreamRateAdmission::not_started(),
                        });
                    };
                    let effective = parse_effective_limits(&stream_run.effective_limits)?;
                    let now = current.metadata.now.unwrap_or(now);
                    if let Some(delay_ms) = consume_stream_rate_slot(
                        &mut stream_run.source_rate_window_started_at,
                        &mut stream_run.source_reads_in_rate_window,
                        effective.max_source_rate_per_second,
                        now,
                    )? {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: StreamRateAdmission::limited(0, delay_ms),
                        });
                    }
                    let attempt =
                        stream_run
                            .source_read_attempts
                            .checked_add(1)
                            .ok_or_else(|| CoreError::InvalidCommand {
                                reason: "stream read retry count overflow".into(),
                            })?;
                    stream_run.source_read_attempts = attempt;
                    let mut next = current.clone();
                    next.control.stream_runs.insert(control_id, stream_run);
                    next.revision = current.revision + 1;
                    Ok(TxnOutcome::commit(TxnMutation {
                        expected_revision: current.revision,
                        snapshot: next,
                        jobs: Vec::new(),
                        write: WriteMode::SaveAndEnqueue,
                        state_mutation: None,
                        value: StreamRateAdmission::started(attempt),
                    }))
                }
            })
            .await?;
        Ok(result.value)
    }

    async fn persist_stream_acknowledgements(
        &self,
        context: &NodeContext,
        job: &Job,
        _claimed: &ExecutionView,
        run: &StreamRunState,
        acknowledgements: &[StreamAckCandidate],
    ) -> Result<(), CoreError> {
        let control_id = run.control_id.clone();
        let acknowledgements = acknowledgements.to_vec();
        let now = self.clock.now();
        let result = self
            .commit_with_lane(context, &job.execution, |current| {
                let control_id = control_id.clone();
                let acknowledgements = acknowledgements.clone();
                async move {
                    let Some(mut stream_run) =
                        current.control.stream_runs.get(&control_id).cloned()
                    else {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: (),
                        });
                    };
                    if stream_run.cancel_requested {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: (),
                        });
                    }
                    for acknowledgement in acknowledgements {
                        let mut removed = 0u64;
                        for delivery_id in acknowledgement.delivery_ids {
                            if stream_run.pending_windows.remove(&delivery_id).is_some() {
                                removed = removed.saturating_add(1);
                            }
                        }
                        if removed == 0 {
                            continue;
                        }
                        let checkpoint = stream_run
                            .partitions
                            .entry(acknowledgement.partition_id)
                            .or_insert_with(StreamPartitionCheckpoint::default);
                        checkpoint.acknowledged_sequence = Some(acknowledgement.through_sequence);
                        checkpoint.cursor_after = Some(acknowledgement.cursor_after);
                        stream_run.windows_acknowledged =
                            stream_run.windows_acknowledged.saturating_add(removed);
                    }
                    let mut next = current.clone();
                    next.control
                        .stream_runs
                        .insert(control_id.clone(), stream_run.clone());
                    next.revision = current.revision + 1;
                    let now = current.metadata.now.unwrap_or(now);
                    let coordinator = coordinator_job(&current, &stream_run, now, "ack")?;
                    Ok(TxnOutcome::commit(TxnMutation {
                        expected_revision: current.revision,
                        snapshot: next,
                        jobs: vec![coordinator],
                        write: WriteMode::SaveAndEnqueue,
                        state_mutation: None,
                        value: (),
                    }))
                }
            })
            .await?;
        if !result.committed {
            return Ok(());
        }
        Ok(())
    }

    async fn persist_stream_manifest_entries(
        &self,
        context: &NodeContext,
        job: &Job,
        claimed: &ExecutionView,
        run: &StreamRunState,
        configuration: &StreamConfiguration,
        acknowledgements: &[StreamAckCandidate],
    ) -> Result<Option<ExecutionView>, CoreError> {
        let Some(store) = self.ports.artifact_store.clone() else {
            return Err(CoreError::AdapterNotConfigured {
                adapter: "ArtifactStorePort for stream manifest indexing".into(),
            });
        };
        if !job.is_current_in(claimed)
            || claimed.control.pause_requested
            || claimed.status != WorkflowStatus::Running
            || run.cancel_requested
            || run.pause_requested
        {
            return Ok(None);
        }
        let template = stream_artifact_reference(&configuration.destination)?;
        let delivery_ids = acknowledgements
            .iter()
            .flat_map(|acknowledgement| acknowledgement.delivery_ids.iter().cloned())
            .collect::<Vec<_>>();
        let base_manifest_reference = run.manifest_reference.clone();
        let now = self.clock.now();
        let stream_context = stream_context(context, job, claimed, now);
        let mut previous = base_manifest_reference.clone();
        let mut indexed_entries = Vec::with_capacity(delivery_ids.len());

        // Artifact I/O stays outside the per-execution lane. The idempotency key makes a retry
        // safe if the subsequent snapshot commit conflicts or the process stops after the write.
        for delivery_id in delivery_ids {
            let Some(window_state) = run.pending_windows.get(&delivery_id) else {
                continue;
            };
            if window_state.manifest_included {
                continue;
            }
            if !matches!(
                window_state.status,
                StreamWindowStatus::Committed | StreamWindowStatus::AckPending
            ) {
                return Err(CoreError::ExecutionConflict);
            }
            let reference = Self::write_stream_manifest_entry(
                store.as_ref(),
                &stream_context,
                &template,
                run,
                window_state,
                &delivery_id,
                previous.as_deref(),
            )
            .await?;
            previous = Some(reference.clone());
            indexed_entries.push(IndexedStreamManifestEntry {
                delivery_id,
                expected_window: window_state.window.clone(),
                expected_output_reference: window_state.output_reference.clone(),
                expected_receipt: window_state.receipt.clone(),
                reference,
            });
        }
        if indexed_entries.is_empty() {
            return Ok(None);
        }

        let control_id = run.control_id.clone();
        let result = self
            .commit_with_lane(context, &job.execution, |current| {
                let control_id = control_id.clone();
                let indexed_entries = indexed_entries.clone();
                let base_manifest_reference = base_manifest_reference.clone();
                let job = job.clone();
                async move {
                    if !job.is_current_in(&current)
                        || current.control.pause_requested
                        || current.status != WorkflowStatus::Running
                    {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: (),
                        });
                    }
                    let Some(mut stream_run) =
                        current.control.stream_runs.get(&control_id).cloned()
                    else {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: (),
                        });
                    };
                    if stream_run.cancel_requested
                        || stream_run.pause_requested
                        || stream_run.manifest_reference != base_manifest_reference
                    {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: (),
                        });
                    }

                    for entry in &indexed_entries {
                        let Some(pending_window) =
                            stream_run.pending_windows.get_mut(&entry.delivery_id)
                        else {
                            return Ok(TxnOutcome::Noop {
                                snapshot: Box::new(current),
                                value: (),
                            });
                        };
                        if pending_window.manifest_included
                            || !matches!(
                                pending_window.status,
                                StreamWindowStatus::Committed | StreamWindowStatus::AckPending
                            )
                            || pending_window.window != entry.expected_window
                            || pending_window.output_reference != entry.expected_output_reference
                            || pending_window.receipt != entry.expected_receipt
                        {
                            return Ok(TxnOutcome::Noop {
                                snapshot: Box::new(current),
                                value: (),
                            });
                        }
                        pending_window.manifest_included = true;
                        stream_run.manifest_reference = Some(entry.reference.clone());
                    }

                    let mut next = current.clone();
                    next.control
                        .stream_runs
                        .insert(control_id.clone(), stream_run.clone());
                    next.revision = current.revision + 1;
                    let coordinator = coordinator_job(
                        &current,
                        &stream_run,
                        current.metadata.now.unwrap_or(now),
                        "manifest-indexed",
                    )?;
                    Ok(TxnOutcome::commit(TxnMutation {
                        expected_revision: current.revision,
                        snapshot: next,
                        jobs: vec![coordinator],
                        write: WriteMode::SaveAndEnqueue,
                        state_mutation: None,
                        value: (),
                    }))
                }
            })
            .await?;
        Ok(Some(result.snapshot))
    }

    async fn write_stream_manifest_entry(
        store: &dyn ArtifactStorePort,
        stream_context: &NodeContext,
        template: &ArtifactRef,
        run: &StreamRunState,
        window_state: &StreamWindowState,
        delivery_id: &str,
        previous: Option<&str>,
    ) -> Result<String, CoreError> {
        let output_reference =
            window_state
                .output_reference
                .as_deref()
                .ok_or_else(|| CoreError::InvalidCommand {
                    reason: "committed stream window is missing its output reference".into(),
                })?;
        let receipt = window_state
            .receipt
            .as_ref()
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "committed stream window is missing its destination receipt".into(),
            })?;
        let window: StreamWindow =
            StreamWindow::deserialize(&window_state.window).map_err(|_| {
                CoreError::InvalidCommand {
                    reason: "invalid persisted stream window".into(),
                }
            })?;
        if window.delivery_id != delivery_id {
            return Err(CoreError::ExecutionConflict);
        }
        let previous_reference = previous.map(str::to_owned);
        let entry = json!({
            "schemaVersion": 1,
            "kind": "flektor.stream.manifest.entry.v1",
            "previous": previous_reference,
            "partitionId": window.partition_id,
            "sequence": window.sequence,
            "deliveryId": delivery_id,
            "outputReference": output_reference,
            "receipt": receipt,
        });
        let bytes = serde_json::to_vec(&entry).map_err(|_| CoreError::InvalidCommand {
            reason: "could not serialize stream manifest entry".into(),
        })?;
        let schema = b"flektor.stream.manifest.entry.v1";
        let fingerprint = ArtifactScope::content_hash(schema);
        let attempt = u32::try_from(stream_context.execution.attempt).map_err(|_| {
            CoreError::InvalidCommand {
                reason: "invalid stream manifest producer attempt".into(),
            }
        })?;
        let identity = format!(
            "{}:{}",
            previous_reference.as_deref().unwrap_or("root"),
            delivery_id
        );
        let metadata = ArtifactWriteMetadata {
            scope: template.scope.clone(),
            content_type: SNAPSHOT_JSON_CONTENT_TYPE.into(),
            format: SNAPSHOT_JSON_FORMAT.into(),
            schema_fingerprint: fingerprint.clone(),
            producer: ArtifactProducer {
                workflow_id: stream_context.execution.workflow_id.clone(),
                version: stream_context.execution.version.clone(),
                execution_id: stream_context.execution.execution.execution_id.to_string(),
                node_id: "stream-manifest".into(),
                attempt,
            },
            retention: template.retention.clone(),
            idempotency_key: stable_stream_key(&run.control_id, "manifest-entry", &identity),
            max_bytes: bytes.len() as u64,
            max_parts: 1,
        };
        let handle = store.begin_write(stream_context, metadata).await?;
        let part = match store.write_part(stream_context, &handle, bytes).await {
            Ok(part) => part,
            Err(error) => {
                let _ = store.cancel_write(stream_context, &handle).await;
                return Err(error);
            }
        };
        let manifest = ArtifactManifest {
            schema_version: ARTIFACT_SCHEMA_VERSION,
            content_type: SNAPSHOT_JSON_CONTENT_TYPE.into(),
            format: SNAPSHOT_JSON_FORMAT.into(),
            schema_fingerprint: fingerprint,
            partitions: vec![ArtifactPartition {
                digest: part.digest,
                byte_size: part.byte_size,
                format: SNAPSHOT_JSON_FORMAT.into(),
                statistics: Default::default(),
            }],
        };
        let reference = match store.finish_write(stream_context, &handle, manifest).await {
            Ok(reference) => reference,
            Err(error) => {
                let _ = store.cancel_write(stream_context, &handle).await;
                return Err(error);
            }
        };
        let encoded_reference =
            serde_json::to_string(&reference).map_err(|_| CoreError::InvalidCommand {
                reason: "could not serialize stream manifest reference".into(),
            })?;
        if encoded_reference.len() > STREAM_MAX_PAYLOAD_REFERENCE_BYTES {
            return Err(CoreError::InvalidCommand {
                reason: "stream manifest reference exceeds its contract limit".into(),
            });
        }
        Ok(encoded_reference)
    }

    async fn pause_stream_source(
        &self,
        context: &NodeContext,
        job: &Job,
        claimed: &ExecutionView,
        run: &StreamRunState,
        configuration: &StreamConfiguration,
        paused: bool,
    ) -> Result<(), CoreError> {
        let Some(source) = self.ports.stream_source.as_deref() else {
            return Err(CoreError::AdapterNotConfigured {
                adapter: "StreamSourcePort".into(),
            });
        };
        let effective = parse_effective_limits(&run.effective_limits)?;
        let stream_context = stream_context(context, job, claimed, self.clock.now());
        self.with_stream_deadline(
            effective.deadline_ms,
            source.set_paused(
                &stream_context,
                StreamPauseRequest {
                    schema_version: 1,
                    endpoint: configuration.source.clone(),
                    paused,
                },
            ),
        )
        .await
        .map_err(provider_result_error)?;

        let control_id = run.control_id.clone();
        let now = self.clock.now();
        self.commit_with_lane(context, &job.execution, |current| {
            let control_id = control_id.clone();
            async move {
                let Some(mut stream_run) = current.control.stream_runs.get(&control_id).cloned()
                else {
                    return Ok(TxnOutcome::Noop {
                        snapshot: Box::new(current),
                        value: (),
                    });
                };
                if stream_run.source_paused == paused {
                    return Ok(TxnOutcome::Noop {
                        snapshot: Box::new(current),
                        value: (),
                    });
                }
                stream_run.source_paused = paused;
                let mut next = current.clone();
                next.control
                    .stream_runs
                    .insert(control_id, stream_run.clone());
                next.revision = current.revision + 1;
                let jobs = if paused {
                    Vec::new()
                } else {
                    vec![coordinator_job(
                        &current,
                        &stream_run,
                        current.metadata.now.unwrap_or(now),
                        "resume-source",
                    )?]
                };
                Ok(TxnOutcome::commit(TxnMutation {
                    expected_revision: current.revision,
                    snapshot: next,
                    jobs,
                    write: WriteMode::SaveAndEnqueue,
                    state_mutation: None,
                    value: (),
                }))
            }
        })
        .await?;
        Ok(())
    }

    async fn persist_stream_window_read(
        &self,
        context: &NodeContext,
        job: &Job,
        _claimed: &ExecutionView,
        run: &StreamRunState,
        window: StreamWindow,
        source_cursor_after: String,
    ) -> Result<(), CoreError> {
        validate_window_sequence(run, &window)?;
        let serialized_window =
            serde_json::to_value(&window).map_err(|_| CoreError::InvalidCommand {
                reason: "invalid stream window".into(),
            })?;
        let observed_cursor = run.source_cursor.clone();
        let control_id = run.control_id.clone();
        let delivery_id = window.delivery_id.clone();
        let new_cursor = source_cursor_after;
        let now = self.clock.now();
        let job = job.clone();
        self.commit_with_lane(context, &job.execution, |current| {
            let job = job.clone();
            let serialized_window = serialized_window.clone();
            let observed_cursor = observed_cursor.clone();
            let new_cursor = new_cursor.clone();
            let control_id = control_id.clone();
            let delivery_id = delivery_id.clone();
            async move {
                if !job.is_current_in(&current)
                    || current.control.pause_requested
                    || current.status != WorkflowStatus::Running
                {
                    return Ok(TxnOutcome::Noop {
                        snapshot: Box::new(current),
                        value: (),
                    });
                }
                let Some(mut stream_run) = current.control.stream_runs.get(&control_id).cloned()
                else {
                    return Ok(TxnOutcome::Noop {
                        snapshot: Box::new(current),
                        value: (),
                    });
                };
                if stream_run.source_cursor != observed_cursor {
                    return Ok(TxnOutcome::Noop {
                        snapshot: Box::new(current),
                        value: (),
                    });
                }
                stream_run.source_read_attempts = 0;
                if let Some(existing) = stream_run.pending_windows.get(&delivery_id) {
                    if existing.window != serialized_window {
                        return Err(CoreError::ExecutionConflict);
                    }
                    return Ok(TxnOutcome::Noop {
                        snapshot: Box::new(current),
                        value: (),
                    });
                }
                let window: StreamWindow =
                    StreamWindow::deserialize(&serialized_window).map_err(|_| {
                        CoreError::InvalidCommand {
                            reason: "invalid stream window".into(),
                        }
                    })?;
                let effective = parse_effective_limits(&stream_run.effective_limits)?;
                if !stream_run.partitions.contains_key(&window.partition_id)
                    && stream_run.partitions.len() >= effective.max_partitions as usize
                {
                    return Err(CoreError::InvalidCommand {
                        reason: "stream partition count exceeds its effective limit".into(),
                    });
                }
                validate_window_sequence(&stream_run, &window)?;
                if stream_run
                    .partitions
                    .get(&window.partition_id)
                    .is_some_and(|partition| partition.paused)
                {
                    return Err(CoreError::InvalidCommand {
                        reason: "stream source returned a paused partition".into(),
                    });
                }
                stream_run.source_cursor = Some(new_cursor);
                stream_run.windows_read =
                    stream_run.windows_read.checked_add(1).ok_or_else(|| {
                        CoreError::InvalidCommand {
                            reason: "stream window count overflow".into(),
                        }
                    })?;
                stream_run.pending_windows.insert(
                    delivery_id.clone(),
                    StreamWindowState {
                        window: serialized_window,
                        created_at: Some(current.metadata.now.unwrap_or(now)),
                        ..StreamWindowState::default()
                    },
                );
                let mut next = current.clone();
                next.control
                    .stream_runs
                    .insert(control_id.clone(), stream_run.clone());
                next.revision = current.revision + 1;
                let parent = parent_node(&current, &stream_run);
                let worker = stream_job(
                    &current,
                    &parent,
                    &control_id,
                    &stream_run.parent_invocation_id,
                    &format!("window:{delivery_id}"),
                    JobKind::StreamWindow {
                        control_id: control_id.clone(),
                        delivery_id,
                    },
                    current.metadata.now.unwrap_or(now),
                )?;
                let (in_flight_windows, in_flight_bytes) = stream_credits(&stream_run)?;
                let has_credits = in_flight_windows < effective.max_in_flight_windows
                    && in_flight_bytes
                        .checked_add(effective.max_window_bytes)
                        .is_some_and(|total| total <= effective.max_in_flight_bytes);
                let mut jobs = vec![worker];
                if has_credits && !stream_run.source_eof {
                    jobs.push(coordinator_job(
                        &current,
                        &stream_run,
                        current.metadata.now.unwrap_or(now),
                        &format!("read:{}", current.revision + 1),
                    )?);
                }
                Ok(TxnOutcome::commit(TxnMutation {
                    expected_revision: current.revision,
                    snapshot: next,
                    jobs,
                    write: WriteMode::SaveAndEnqueue,
                    state_mutation: None,
                    value: (),
                }))
            }
        })
        .await?;
        Ok(())
    }

    async fn persist_stream_eof(
        &self,
        context: &NodeContext,
        job: &Job,
        _claimed: &ExecutionView,
        run: &StreamRunState,
    ) -> Result<(), CoreError> {
        let control_id = run.control_id.clone();
        let now = self.clock.now();
        let job = job.clone();
        self.commit_with_lane(context, &job.execution, |current| {
            let control_id = control_id.clone();
            let job = job.clone();
            async move {
                if !job.is_current_in(&current) {
                    return Ok(TxnOutcome::Noop {
                        snapshot: Box::new(current),
                        value: (),
                    });
                }
                let Some(mut stream_run) = current.control.stream_runs.get(&control_id).cloned()
                else {
                    return Ok(TxnOutcome::Noop {
                        snapshot: Box::new(current),
                        value: (),
                    });
                };
                stream_run.source_eof = true;
                stream_run.source_read_attempts = 0;
                stream_run.phase = StreamRunPhase::Draining;
                let mut next = current.clone();
                next.control
                    .stream_runs
                    .insert(control_id, stream_run.clone());
                next.revision = current.revision + 1;
                let coordinator = coordinator_job(
                    &current,
                    &stream_run,
                    current.metadata.now.unwrap_or(now),
                    &format!("eof:{}", current.revision + 1),
                )?;
                Ok(TxnOutcome::commit(TxnMutation {
                    expected_revision: current.revision,
                    snapshot: next,
                    jobs: vec![coordinator],
                    write: WriteMode::SaveAndEnqueue,
                    state_mutation: None,
                    value: (),
                }))
            }
        })
        .await?;
        Ok(())
    }

    async fn schedule_stream_poll(
        &self,
        context: &NodeContext,
        job: &Job,
        claimed: &ExecutionView,
        run: &StreamRunState,
        delay_ms: u64,
        reset_read_attempts: bool,
    ) -> Result<(), CoreError> {
        let control_id = run.control_id.clone();
        let now = self.clock.now();
        let saved = self
            .commit_with_lane(context, &job.execution, |current| {
                let control_id = control_id.clone();
                async move {
                    let Some(mut stream_run) =
                        current.control.stream_runs.get(&control_id).cloned()
                    else {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: (),
                        });
                    };
                    if stream_run.cancel_requested || current.control.pause_requested {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: (),
                        });
                    }
                    stream_run.poll_generation = stream_run.poll_generation.saturating_add(1);
                    if reset_read_attempts {
                        stream_run.source_read_attempts = 0;
                    }
                    let mut next = current.clone();
                    next.control
                        .stream_runs
                        .insert(control_id, stream_run.clone());
                    next.revision = current.revision + 1;
                    Ok(TxnOutcome::commit(TxnMutation {
                        expected_revision: current.revision,
                        snapshot: next,
                        jobs: Vec::new(),
                        write: WriteMode::SaveAndEnqueue,
                        state_mutation: None,
                        value: (),
                    }))
                }
            })
            .await?;
        if !saved.committed {
            return Ok(());
        }
        let Some(scheduler) = self.ports.scheduler.as_deref() else {
            return Err(CoreError::AdapterNotConfigured {
                adapter: "SchedulerAdapter".into(),
            });
        };
        let Some(stream_run) = saved.snapshot.control.stream_runs.get(&run.control_id) else {
            return Ok(());
        };
        let generation = stream_run.poll_generation;
        let node = parent_node(&saved.snapshot, stream_run);
        let schedule_context = stream_context(context, job, &saved.snapshot, now);
        let invocation_id = format!(
            "{}:stream-poll:{}:{}",
            stream_run.parent_invocation_id, stream_run.control_id, generation
        );
        scheduler
            .schedule(
                &schedule_context,
                None,
                ScheduleRequest {
                    execution: job.execution.clone(),
                    invocation_id,
                    node_id: stream_run.parent_node.clone(),
                    node,
                    wake_at: now + ChronoDuration::milliseconds(delay_ms as i64),
                    payload: JsonMap::from_iter([
                        (
                            "streamControlId".into(),
                            Value::String(run.control_id.clone()),
                        ),
                        ("streamPollGeneration".into(), json!(generation)),
                    ]),
                },
            )
            .await?;
        let _ = claimed;
        Ok(())
    }

    async fn finish_finite_stream(
        &self,
        context: &NodeContext,
        job: &Job,
        claimed: &ExecutionView,
        run: &StreamRunState,
        configuration: &StreamConfiguration,
        deadline_ms: Option<u64>,
    ) -> Result<(), CoreError> {
        let Some(destination) = self.ports.stream_destination.as_deref() else {
            return Err(CoreError::AdapterNotConfigured {
                adapter: "StreamDestinationPort".into(),
            });
        };
        let now = self.clock.now();
        let stream_context = stream_context(context, job, claimed, now);
        let request = StreamFinishRequest {
            schema_version: 1,
            endpoint: configuration.destination.clone(),
            idempotency_key: stable_stream_key(
                &run.control_id,
                "finish",
                &run.parent_invocation_id,
            ),
            total_windows: run.windows_committed,
            total_bytes: run.bytes_processed,
            total_records: None,
            manifest_reference: run.manifest_reference.clone(),
        };
        request.validate()?;
        let receipt = self
            .with_stream_deadline(deadline_ms, destination.finish(&stream_context, request))
            .await
            .map_err(provider_result_error)?;
        if receipt.validate().is_err() {
            return self
                .finish_stream_with_error(context, job, claimed, run, "INVALID_FINAL_RECEIPT")
                .await;
        }
        self.persist_stream_terminal(context, job, run, Some(receipt), None)
            .await
    }

    async fn process_stream_window(
        &self,
        context: &NodeContext,
        job: &Job,
        claimed: &ExecutionView,
        run: &StreamRunState,
        delivery_id: &str,
    ) -> Result<(), CoreError> {
        let Some(window_state) = run.pending_windows.get(delivery_id) else {
            return Ok(());
        };
        if matches!(
            window_state.status,
            StreamWindowStatus::Committed
                | StreamWindowStatus::AckPending
                | StreamWindowStatus::Failed
        ) {
            return Ok(());
        }
        let configuration = parse_stream_configuration(&run.configuration)?;
        let effective = parse_effective_limits(&run.effective_limits)?;
        let window: StreamWindow =
            StreamWindow::deserialize(&window_state.window).map_err(|_| {
                CoreError::InvalidCommand {
                    reason: "invalid persisted stream window".into(),
                }
            })?;
        window.validate(&effective)?;
        let worker_admission = self
            .start_stream_window_attempt(context, job, run, delivery_id)
            .await?;
        if let Some(delay_ms) = worker_admission.retry_after_ms {
            self.schedule_stream_window_wake(
                context,
                job,
                StreamWindowWakeSchedule {
                    claimed,
                    run,
                    delivery_id,
                    attempt: worker_admission.attempt,
                    delay_ms,
                },
            )
            .await?;
            return Ok(());
        }
        if worker_admission.attempt == 0 {
            return Ok(());
        }

        let runtime = self
            .node_runtime_for(&claimed.definition.workflow.id)
            .with_tools(claimed.definition.tools.clone());
        let now = self.clock.now();
        let idempotency_key = stable_stream_key(
            &run.control_id,
            "window-write",
            &format!(
                "{}:{}:{}",
                window.partition_id, window.sequence, window.delivery_id
            ),
        );
        let mut metadata = claimed.metadata.clone();
        metadata.now = Some(now);
        metadata.idempotency_key = idempotency_key.clone();
        let stream_context = context.with_execution(&job.execution, &job.invocation_id, &metadata);
        let item = stream_window_metadata(&window);
        let transformed = if configuration.body.is_empty() {
            item.clone()
        } else {
            match execute::run_inline_body(
                &stream_context,
                &runtime,
                &configuration.body,
                "window",
                &item,
            )
            .await
            {
                Ok(value) => value,
                Err(_) => {
                    return self
                        .fail_stream_window(
                            context,
                            job,
                            claimed,
                            run,
                            &window,
                            "STREAM_PROCESSING_FAILED",
                        )
                        .await;
                }
            }
        };
        if serde_json::to_vec(&transformed).map_or(true, |bytes| {
            bytes.len() as u64 > effective.max_window_bytes
        }) {
            return self
                .fail_stream_window(
                    context,
                    job,
                    claimed,
                    run,
                    &window,
                    "STREAM_RESULT_TOO_LARGE",
                )
                .await;
        }
        let output_reference = if configuration.body.is_empty() {
            window.payload_reference.clone()
        } else {
            let Some(reference) = transformed
                .get("outputReference")
                .or_else(|| transformed.get("payloadReference"))
                .and_then(Value::as_str)
                .filter(|reference| !reference.trim().is_empty())
            else {
                return self
                    .fail_stream_window(
                        context,
                        job,
                        claimed,
                        run,
                        &window,
                        "STREAM_OUTPUT_REFERENCE_REQUIRED",
                    )
                    .await;
            };
            reference.to_owned()
        };
        let output_bytes = transformed
            .get("byteCount")
            .and_then(Value::as_u64)
            .unwrap_or(window.byte_count);
        let output_records = transformed
            .get("recordCount")
            .and_then(Value::as_u64)
            .or(window.record_count);
        let request = StreamWriteRequest {
            schema_version: 1,
            endpoint: configuration.destination.clone(),
            delivery_id: window.delivery_id.clone(),
            idempotency_key,
            output_reference: output_reference.clone(),
            byte_count: output_bytes,
            record_count: output_records,
        };
        if request.validate(&effective).is_err() {
            return self
                .fail_stream_window(context, job, claimed, run, &window, "INVALID_STREAM_OUTPUT")
                .await;
        }
        let Some(destination) = self.ports.stream_destination.as_deref() else {
            return Err(CoreError::AdapterNotConfigured {
                adapter: "StreamDestinationPort".into(),
            });
        };
        let destination_admission = self
            .start_stream_destination_commit(
                context,
                job,
                run,
                delivery_id,
                worker_admission.attempt,
            )
            .await?;
        if let Some(delay_ms) = destination_admission.retry_after_ms {
            self.schedule_stream_window_wake(
                context,
                job,
                StreamWindowWakeSchedule {
                    claimed,
                    run,
                    delivery_id,
                    attempt: destination_admission.window_attempt,
                    delay_ms,
                },
            )
            .await?;
            return Ok(());
        }
        if destination_admission.destination_attempt == 0 {
            return Ok(());
        }
        let receipt = self
            .with_stream_deadline(
                effective.deadline_ms,
                destination.commit_window(&stream_context, request.clone()),
            )
            .await;
        let receipt = match receipt {
            Ok(receipt) => receipt,
            Err(error) => {
                error.validate()?;
                if error.class == StreamProviderErrorClass::Permanent {
                    return self
                        .fail_stream_window(context, job, claimed, run, &window, &error.code)
                        .await;
                }
                if destination_admission.destination_attempt <= effective.max_retries {
                    return self
                        .retry_stream_window(
                            context,
                            job,
                            run,
                            delivery_id,
                            destination_admission.window_attempt,
                            error,
                        )
                        .await;
                }
                return self
                    .fail_stream_window(context, job, claimed, run, &window, &error.code)
                    .await;
            }
        };
        if receipt.validate(&request).is_err() {
            return self
                .fail_stream_window(
                    context,
                    job,
                    claimed,
                    run,
                    &window,
                    "INVALID_DESTINATION_RECEIPT",
                )
                .await;
        }
        self.persist_stream_receipt(context, job, run, &request, receipt)
            .await
    }

    async fn start_stream_window_attempt(
        &self,
        context: &NodeContext,
        job: &Job,
        run: &StreamRunState,
        delivery_id: &str,
    ) -> Result<StreamRateAdmission, CoreError> {
        let control_id = run.control_id.clone();
        let delivery_id = delivery_id.to_owned();
        let now = self.clock.now();
        let result = self
            .commit_with_lane(context, &job.execution, |current| {
                let control_id = control_id.clone();
                let delivery_id = delivery_id.clone();
                let job = job.clone();
                async move {
                    if !job.is_current_in(&current) || current.control.pause_requested {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: StreamRateAdmission::not_started(),
                        });
                    }
                    let Some(mut stream_run) =
                        current.control.stream_runs.get(&control_id).cloned()
                    else {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: StreamRateAdmission::not_started(),
                        });
                    };
                    if stream_run.pause_requested
                        || stream_run.cancel_requested
                        || !matches!(
                            stream_run.phase,
                            StreamRunPhase::Active | StreamRunPhase::Draining
                        )
                    {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: StreamRateAdmission::not_started(),
                        });
                    }
                    let effective = parse_effective_limits(&stream_run.effective_limits)?;
                    let Some((window_status, retry_at)) = stream_run
                        .pending_windows
                        .get(&delivery_id)
                        .map(|window| (window.status, window.retry_at))
                    else {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: StreamRateAdmission::not_started(),
                        });
                    };
                    if !matches!(
                        window_status,
                        StreamWindowStatus::Pending | StreamWindowStatus::Running
                    ) {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: StreamRateAdmission::not_started(),
                        });
                    }
                    if let Some(retry_at) = retry_at.filter(|retry_at| *retry_at > now) {
                        let delay_ms = retry_at
                            .signed_duration_since(now)
                            .num_milliseconds()
                            .max(1) as u64;
                        let attempt = stream_run
                            .pending_windows
                            .get(&delivery_id)
                            .map_or(0, |window| window.attempts);
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: StreamRateAdmission::limited(attempt, delay_ms),
                        });
                    }
                    let running = stream_run
                        .pending_windows
                        .values()
                        .filter(|candidate| candidate.status == StreamWindowStatus::Running)
                        .count();
                    let running_without_this_window = running
                        .saturating_sub(usize::from(window_status == StreamWindowStatus::Running));
                    if running_without_this_window >= usize::from(effective.max_concurrency) {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: StreamRateAdmission::not_started(),
                        });
                    }
                    let Some(window) = stream_run.pending_windows.get_mut(&delivery_id) else {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: StreamRateAdmission::not_started(),
                        });
                    };
                    window.attempts = window.attempts.checked_add(1).ok_or_else(|| {
                        CoreError::InvalidCommand {
                            reason: "stream retry count overflow".into(),
                        }
                    })?;
                    window.status = StreamWindowStatus::Running;
                    window.retry_at = None;
                    window
                        .created_at
                        .get_or_insert(current.metadata.now.unwrap_or(now));
                    let attempt = window.attempts;
                    let mut next = current.clone();
                    next.control.stream_runs.insert(control_id, stream_run);
                    next.revision = current.revision + 1;
                    Ok(TxnOutcome::commit(TxnMutation {
                        expected_revision: current.revision,
                        snapshot: next,
                        jobs: Vec::new(),
                        write: WriteMode::SaveAndEnqueue,
                        state_mutation: None,
                        value: StreamRateAdmission::started(attempt),
                    }))
                }
            })
            .await?;
        Ok(result.value)
    }

    async fn start_stream_destination_commit(
        &self,
        context: &NodeContext,
        job: &Job,
        run: &StreamRunState,
        delivery_id: &str,
        window_attempt: u32,
    ) -> Result<StreamDestinationAdmission, CoreError> {
        let control_id = run.control_id.clone();
        let delivery_id = delivery_id.to_owned();
        let job = job.clone();
        let now = self.clock.now();
        let result = self
            .commit_with_lane(context, &job.execution, |current| {
                let control_id = control_id.clone();
                let delivery_id = delivery_id.clone();
                let job = job.clone();
                async move {
                    if !job.is_current_in(&current) || current.control.pause_requested {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: StreamDestinationAdmission::not_started(),
                        });
                    }
                    let Some(mut stream_run) =
                        current.control.stream_runs.get(&control_id).cloned()
                    else {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: StreamDestinationAdmission::not_started(),
                        });
                    };
                    if stream_run.pause_requested
                        || stream_run.cancel_requested
                        || !matches!(
                            stream_run.phase,
                            StreamRunPhase::Active | StreamRunPhase::Draining
                        )
                    {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: StreamDestinationAdmission::not_started(),
                        });
                    }
                    let effective = parse_effective_limits(&stream_run.effective_limits)?;
                    let Some(window) = stream_run.pending_windows.get(&delivery_id) else {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: StreamDestinationAdmission::not_started(),
                        });
                    };
                    if window.status != StreamWindowStatus::Running
                        || window.attempts != window_attempt
                    {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: StreamDestinationAdmission::not_started(),
                        });
                    }
                    if let Some(delay_ms) = consume_stream_rate_slot(
                        &mut stream_run.destination_rate_window_started_at,
                        &mut stream_run.destination_commits_in_rate_window,
                        effective.max_destination_rate_per_second,
                        current.metadata.now.unwrap_or(now),
                    )? {
                        let Some(window) = stream_run.pending_windows.get_mut(&delivery_id) else {
                            return Ok(TxnOutcome::Noop {
                                snapshot: Box::new(current),
                                value: StreamDestinationAdmission::not_started(),
                            });
                        };
                        window.status = StreamWindowStatus::Pending;
                        window.retry_at = Some(
                            current.metadata.now.unwrap_or(now)
                                + ChronoDuration::milliseconds(delay_ms as i64),
                        );
                        let destination_attempt = window.destination_attempts;
                        let mut next = current.clone();
                        next.control.stream_runs.insert(control_id, stream_run);
                        next.revision = current.revision + 1;
                        return Ok(TxnOutcome::commit(TxnMutation {
                            expected_revision: current.revision,
                            snapshot: next,
                            jobs: Vec::new(),
                            write: WriteMode::SaveAndEnqueue,
                            state_mutation: None,
                            value: StreamDestinationAdmission::limited(
                                window_attempt,
                                destination_attempt,
                                delay_ms,
                            ),
                        }));
                    }
                    let window = stream_run
                        .pending_windows
                        .get_mut(&delivery_id)
                        .ok_or(CoreError::ExecutionConflict)?;
                    window.destination_attempts = window
                        .destination_attempts
                        .checked_add(1)
                        .ok_or_else(|| CoreError::InvalidCommand {
                            reason: "stream destination attempt count overflow".into(),
                        })?;
                    let destination_attempt = window.destination_attempts;
                    let mut next = current.clone();
                    next.control.stream_runs.insert(control_id, stream_run);
                    next.revision = current.revision + 1;
                    Ok(TxnOutcome::commit(TxnMutation {
                        expected_revision: current.revision,
                        snapshot: next,
                        jobs: Vec::new(),
                        write: WriteMode::SaveAndEnqueue,
                        state_mutation: None,
                        value: StreamDestinationAdmission::started(
                            window_attempt,
                            destination_attempt,
                        ),
                    }))
                }
            })
            .await?;
        Ok(if result.committed {
            result.value
        } else {
            StreamDestinationAdmission::not_started()
        })
    }

    async fn persist_stream_receipt(
        &self,
        context: &NodeContext,
        job: &Job,
        run: &StreamRunState,
        request: &StreamWriteRequest,
        receipt: StreamReceipt,
    ) -> Result<(), CoreError> {
        let control_id = run.control_id.clone();
        let delivery_id = request.delivery_id.clone();
        let output_reference = request.output_reference.clone();
        let output_bytes = request.byte_count;
        let receipt = serde_json::to_value(receipt).map_err(|_| CoreError::InvalidCommand {
            reason: "invalid stream receipt".into(),
        })?;
        let now = self.clock.now();
        let job = job.clone();
        self.commit_with_lane(context, &job.execution, |current| {
            let control_id = control_id.clone();
            let delivery_id = delivery_id.clone();
            let output_reference = output_reference.clone();
            let receipt = receipt.clone();
            let job = job.clone();
            async move {
                if !job.is_current_in(&current) {
                    return Ok(TxnOutcome::Noop {
                        snapshot: Box::new(current),
                        value: (),
                    });
                }
                let Some(mut stream_run) = current.control.stream_runs.get(&control_id).cloned()
                else {
                    return Ok(TxnOutcome::Noop {
                        snapshot: Box::new(current),
                        value: (),
                    });
                };
                let Some(window) = stream_run.pending_windows.get_mut(&delivery_id) else {
                    return Ok(TxnOutcome::Noop {
                        snapshot: Box::new(current),
                        value: (),
                    });
                };
                if window.status == StreamWindowStatus::Committed {
                    return Ok(TxnOutcome::Noop {
                        snapshot: Box::new(current),
                        value: (),
                    });
                }
                window.status = StreamWindowStatus::Committed;
                window.output_reference = Some(output_reference);
                window.receipt = Some(receipt);
                window.error_code = None;
                stream_run.windows_committed = stream_run
                    .windows_committed
                    .checked_add(1)
                    .ok_or_else(|| CoreError::InvalidCommand {
                        reason: "stream commit count overflow".into(),
                    })?;
                stream_run.bytes_processed = stream_run
                    .bytes_processed
                    .checked_add(output_bytes)
                    .ok_or_else(|| CoreError::InvalidCommand {
                    reason: "stream byte count overflow".into(),
                })?;
                let coordinator = coordinator_job(
                    &current,
                    &stream_run,
                    current.metadata.now.unwrap_or(now),
                    &format!("receipt:{}", current.revision + 1),
                )?;
                let mut next = current.clone();
                next.control.stream_runs.insert(control_id, stream_run);
                next.revision = current.revision + 1;
                Ok(TxnOutcome::commit(TxnMutation {
                    expected_revision: current.revision,
                    snapshot: next,
                    jobs: vec![coordinator],
                    write: WriteMode::SaveAndEnqueue,
                    state_mutation: None,
                    value: (),
                }))
            }
        })
        .await?;
        Ok(())
    }

    async fn retry_stream_window(
        &self,
        context: &NodeContext,
        job: &Job,
        run: &StreamRunState,
        delivery_id: &str,
        attempt: u32,
        error: StreamProviderError,
    ) -> Result<(), CoreError> {
        let control_id = run.control_id.clone();
        let delivery_id = delivery_id.to_owned();
        let error_code = error.code;
        let now = self.clock.now();
        let delay_ms = error.retry_after_ms.unwrap_or_else(|| {
            100u64
                .saturating_mul(
                    1u64.checked_shl(attempt.saturating_sub(1).min(8))
                        .unwrap_or(1),
                )
                .min(30_000)
        });
        let saved = self
            .commit_with_lane(context, &job.execution, |current| {
                let control_id = control_id.clone();
                let delivery_id = delivery_id.clone();
                let error_code = error_code.clone();
                async move {
                    let Some(mut stream_run) =
                        current.control.stream_runs.get(&control_id).cloned()
                    else {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: (),
                        });
                    };
                    let Some(window) = stream_run.pending_windows.get_mut(&delivery_id) else {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: (),
                        });
                    };
                    if window.attempts != attempt {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: (),
                        });
                    }
                    window.status = StreamWindowStatus::Pending;
                    window.retry_at = Some(
                        current.metadata.now.unwrap_or(now)
                            + ChronoDuration::milliseconds(delay_ms as i64),
                    );
                    window.error_code = Some(error_code);
                    stream_run.windows_retried = stream_run.windows_retried.saturating_add(1);
                    let mut next = current.clone();
                    next.control.stream_runs.insert(control_id, stream_run);
                    next.revision = current.revision + 1;
                    Ok(TxnOutcome::commit(TxnMutation {
                        expected_revision: current.revision,
                        snapshot: next,
                        jobs: Vec::new(),
                        write: WriteMode::SaveAndEnqueue,
                        state_mutation: None,
                        value: (),
                    }))
                }
            })
            .await?;
        if !saved.committed {
            return Ok(());
        }
        let Some(scheduler) = self.ports.scheduler.as_deref() else {
            return Err(CoreError::AdapterNotConfigured {
                adapter: "SchedulerAdapter".into(),
            });
        };
        let Some(stream_run) = saved.snapshot.control.stream_runs.get(&run.control_id) else {
            return Ok(());
        };
        scheduler
            .schedule(
                context,
                None,
                ScheduleRequest {
                    execution: job.execution.clone(),
                    invocation_id: format!(
                        "{}:stream-retry:{}:{}",
                        stream_run.parent_invocation_id, delivery_id, attempt
                    ),
                    node_id: stream_run.parent_node.clone(),
                    node: parent_node(&saved.snapshot, stream_run),
                    wake_at: now + ChronoDuration::milliseconds(delay_ms as i64),
                    payload: StreamDelivery::new(control_id, delivery_id, attempt).to_event_map(),
                },
            )
            .await?;
        Ok(())
    }

    async fn schedule_stream_window_wake(
        &self,
        context: &NodeContext,
        job: &Job,
        request: StreamWindowWakeSchedule<'_>,
    ) -> Result<(), CoreError> {
        let StreamWindowWakeSchedule {
            claimed,
            run,
            delivery_id,
            attempt,
            delay_ms,
        } = request;
        let Some(scheduler) = self.ports.scheduler.as_deref() else {
            return Err(CoreError::AdapterNotConfigured {
                adapter: "SchedulerAdapter".into(),
            });
        };
        let now = self.clock.now();
        let stream_context = stream_context(context, job, claimed, now);
        scheduler
            .schedule(
                &stream_context,
                None,
                ScheduleRequest {
                    execution: job.execution.clone(),
                    invocation_id: format!(
                        "{}:stream-window-wake:{}:{}:{}",
                        run.parent_invocation_id,
                        delivery_id,
                        attempt,
                        now.timestamp_millis()
                    ),
                    node_id: run.parent_node.clone(),
                    node: parent_node(claimed, run),
                    wake_at: now + ChronoDuration::milliseconds(delay_ms as i64),
                    payload: StreamDelivery::new(
                        run.control_id.clone(),
                        delivery_id.to_owned(),
                        attempt,
                    )
                    .to_event_map(),
                },
            )
            .await?;
        Ok(())
    }

    async fn fail_stream_window(
        &self,
        context: &NodeContext,
        job: &Job,
        claimed: &ExecutionView,
        run: &StreamRunState,
        window: &StreamWindow,
        error_code: &str,
    ) -> Result<(), CoreError> {
        let configuration = parse_stream_configuration(&run.configuration)?;
        let Some(source) = self.ports.stream_source.as_deref() else {
            return Err(CoreError::AdapterNotConfigured {
                adapter: "StreamSourcePort".into(),
            });
        };
        let effective = parse_effective_limits(&run.effective_limits)?;
        let stream_context = stream_context(context, job, claimed, self.clock.now());
        self.with_stream_deadline(
            effective.deadline_ms,
            source.control_partition(
                &stream_context,
                StreamPartitionControlRequest {
                    schema_version: 1,
                    endpoint: configuration.source,
                    partition_id: window.partition_id.clone(),
                    action: StreamPartitionAction::Pause,
                },
            ),
        )
        .await
        .map_err(provider_result_error)?;
        let control_id = run.control_id.clone();
        let delivery_id = window.delivery_id.clone();
        let error_code = error_code.to_owned();
        let now = self.clock.now();
        let job = job.clone();
        self.commit_with_lane(context, &job.execution, |current| {
            let control_id = control_id.clone();
            let delivery_id = delivery_id.clone();
            let error_code = error_code.clone();
            async move {
                let Some(mut stream_run) = current.control.stream_runs.get(&control_id).cloned()
                else {
                    return Ok(TxnOutcome::Noop {
                        snapshot: Box::new(current),
                        value: (),
                    });
                };
                let Some(window_state) = stream_run.pending_windows.get_mut(&delivery_id) else {
                    return Ok(TxnOutcome::Noop {
                        snapshot: Box::new(current),
                        value: (),
                    });
                };
                if window_state.status == StreamWindowStatus::Failed {
                    return Ok(TxnOutcome::Noop {
                        snapshot: Box::new(current),
                        value: (),
                    });
                }
                window_state.status = StreamWindowStatus::Failed;
                window_state.error_code = Some(error_code.clone());
                window_state.retry_at = None;
                let checkpoint = stream_run
                    .partitions
                    .entry(window.partition_id.clone())
                    .or_insert_with(StreamPartitionCheckpoint::default);
                checkpoint.paused = true;
                checkpoint.error_code = Some(error_code);
                stream_run.windows_failed = stream_run.windows_failed.saturating_add(1);
                let coordinator = coordinator_job(
                    &current,
                    &stream_run,
                    current.metadata.now.unwrap_or(now),
                    &format!("partition-failed:{}", current.revision + 1),
                )?;
                let mut next = current.clone();
                next.control.stream_runs.insert(control_id, stream_run);
                next.revision = current.revision + 1;
                Ok(TxnOutcome::commit(TxnMutation {
                    expected_revision: current.revision,
                    snapshot: next,
                    jobs: vec![coordinator],
                    write: WriteMode::SaveAndEnqueue,
                    state_mutation: None,
                    value: (),
                }))
            }
        })
        .await?;
        Ok(())
    }

    async fn finish_stream_with_error(
        &self,
        context: &NodeContext,
        job: &Job,
        _claimed: &ExecutionView,
        run: &StreamRunState,
        error_code: &str,
    ) -> Result<(), CoreError> {
        self.persist_stream_terminal(context, job, run, None, Some(error_code.to_owned()))
            .await
    }

    async fn persist_stream_terminal(
        &self,
        context: &NodeContext,
        job: &Job,
        run: &StreamRunState,
        receipt: Option<StreamFinalReceipt>,
        error_code: Option<String>,
    ) -> Result<(), CoreError> {
        let control_id = run.control_id.clone();
        let receipt = receipt
            .map(|receipt| {
                serde_json::to_value(receipt).map_err(|_| CoreError::InvalidCommand {
                    reason: "invalid final stream receipt".into(),
                })
            })
            .transpose()?;
        let now = self.clock.now();
        let job = job.clone();
        self.commit_with_lane(context, &job.execution, |current| {
            let control_id = control_id.clone();
            let receipt = receipt.clone();
            let error_code = error_code.clone();
            async move {
                let Some(mut stream_run) = current.control.stream_runs.get(&control_id).cloned()
                else {
                    return Ok(TxnOutcome::Noop {
                        snapshot: Box::new(current),
                        value: (),
                    });
                };
                if stream_run.phase == StreamRunPhase::Completed
                    || stream_run.phase == StreamRunPhase::Failed
                    || stream_run.phase == StreamRunPhase::Cancelled
                {
                    return Ok(TxnOutcome::Noop {
                        snapshot: Box::new(current),
                        value: (),
                    });
                }
                stream_run.phase = if error_code.is_some() {
                    StreamRunPhase::Failed
                } else {
                    StreamRunPhase::Completed
                };
                stream_run.final_receipt = receipt.clone();
                stream_run.error_code = error_code.clone();
                let parent = parent_node(&current, &stream_run);
                let wake =
                    parent_stream_wake(&current, &stream_run, &parent, now, receipt, error_code)?;
                let mut next = current.clone();
                next.control.stream_runs.insert(control_id, stream_run);
                next.revision = current.revision + 1;
                Ok(TxnOutcome::commit(TxnMutation {
                    expected_revision: current.revision,
                    snapshot: next,
                    jobs: vec![wake],
                    write: WriteMode::SaveAndEnqueue,
                    state_mutation: None,
                    value: (),
                }))
            }
        })
        .await?;
        Ok(())
    }

    async fn with_stream_deadline<T, F>(
        &self,
        deadline_ms: Option<u64>,
        future: F,
    ) -> Result<T, StreamProviderError>
    where
        F: FutureFuture<Output = Result<T, StreamProviderError>>,
    {
        let timeout = deadline_ms.unwrap_or(86_400_000).max(1);
        match TimeTimeout(TimeDuration::from_millis(timeout), future).await {
            Ok(result) => result,
            Err(_) => Err(StreamProviderError {
                schema_version: 1,
                code: "PROVIDER_TIMEOUT".into(),
                class: StreamProviderErrorClass::Transient,
                retry_after_ms: None,
            }),
        }
    }

    async fn release_claim_result<T>(
        &self,
        context: &NodeContext,
        job: &Job,
        result: Result<T, CoreError>,
    ) -> Result<T, CoreError> {
        match result {
            Ok(value) => {
                self.release_job_claim(context, job).await?;
                Ok(value)
            }
            Err(error) => {
                self.release_job_claim(context, job).await?;
                Err(error)
            }
        }
    }

    pub(crate) fn resume_stream_jobs(
        &self,
        view: &mut ExecutionView,
        now: DateTime<Utc>,
    ) -> Result<Vec<Job>, CoreError> {
        let control_ids = view.control.stream_runs.keys().cloned().collect::<Vec<_>>();
        let mut jobs = Vec::new();
        for control_id in control_ids {
            let Some(mut run) = view.control.stream_runs.get(&control_id).cloned() else {
                continue;
            };
            if !matches!(
                run.phase,
                StreamRunPhase::Active | StreamRunPhase::Draining | StreamRunPhase::Finishing
            ) || run.cancel_requested
            {
                continue;
            }
            run.pause_requested = false;
            let mut pending_delivery_ids = Vec::new();
            for (delivery_id, window) in &mut run.pending_windows {
                if matches!(
                    window.status,
                    StreamWindowStatus::Pending | StreamWindowStatus::Running
                ) {
                    window.status = StreamWindowStatus::Pending;
                    pending_delivery_ids.push(delivery_id.clone());
                }
            }
            view.control
                .stream_runs
                .insert(control_id.clone(), run.clone());
            jobs.push(coordinator_job(
                view,
                &run,
                now,
                &format!("resume:{}:{}", control_id, view.revision + 1),
            )?);
            for delivery_id in pending_delivery_ids {
                jobs.push(window_job(view, &run, &delivery_id, now)?);
            }
        }
        Ok(jobs)
    }

    pub(crate) async fn pause_stream_sources_for_execution(
        &self,
        context: &NodeContext,
        view: &ExecutionView,
    ) -> Result<ExecutionView, CoreError> {
        let should_pause = view.control.pause_requested || view.status.is_terminal();
        if !should_pause {
            return Ok(view.clone());
        }
        let mut streams = Vec::new();
        for run in view.control.stream_runs.values() {
            if run.source_paused || (!run.cancel_requested && !view.control.pause_requested) {
                continue;
            }
            let configuration = parse_stream_configuration(&run.configuration)?;
            if configuration.mode == StreamMode::Continuous {
                streams.push((
                    run.control_id.clone(),
                    run.parent_invocation_id.clone(),
                    configuration,
                    run.effective_limits.clone(),
                ));
            }
        }
        if streams.is_empty() {
            return Ok(view.clone());
        }
        let Some(source) = self.ports.stream_source.as_deref() else {
            return Err(CoreError::AdapterNotConfigured {
                adapter: "StreamSourcePort".into(),
            });
        };
        let mut latest = view.clone();
        for (control_id, invocation_id, configuration, effective_value) in streams {
            let effective = parse_effective_limits(&effective_value)?;
            let provider_context =
                context.with_execution(&latest.execution, &invocation_id, &latest.metadata);
            self.with_stream_deadline(
                effective.deadline_ms,
                source.set_paused(
                    &provider_context,
                    StreamPauseRequest {
                        schema_version: 1,
                        endpoint: configuration.source,
                        paused: true,
                    },
                ),
            )
            .await
            .map_err(provider_result_error)?;
            let result = self
                .commit_with_lane(context, &latest.execution, |current| {
                    let control_id = control_id.clone();
                    async move {
                        let Some(mut stream_run) =
                            current.control.stream_runs.get(&control_id).cloned()
                        else {
                            return Ok(TxnOutcome::Noop {
                                snapshot: Box::new(current),
                                value: (),
                            });
                        };
                        if stream_run.source_paused {
                            return Ok(TxnOutcome::Noop {
                                snapshot: Box::new(current),
                                value: (),
                            });
                        }
                        stream_run.source_paused = true;
                        let mut next = current.clone();
                        next.control.stream_runs.insert(control_id, stream_run);
                        next.revision = current.revision + 1;
                        Ok(TxnOutcome::commit(TxnMutation {
                            expected_revision: current.revision,
                            snapshot: next,
                            jobs: Vec::new(),
                            write: WriteMode::Lifecycle,
                            state_mutation: None,
                            value: (),
                        }))
                    }
                })
                .await?;
            latest = result.snapshot;
        }
        Ok(latest)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct StreamAckCandidate {
    partition_id: String,
    through_sequence: u64,
    cursor_after: String,
    delivery_ids: Vec<String>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct StreamRateAdmission {
    attempt: u32,
    retry_after_ms: Option<u64>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct StreamDestinationAdmission {
    window_attempt: u32,
    destination_attempt: u32,
    retry_after_ms: Option<u64>,
}

impl StreamDestinationAdmission {
    fn not_started() -> Self {
        Self::default()
    }

    fn started(window_attempt: u32, destination_attempt: u32) -> Self {
        Self {
            window_attempt,
            destination_attempt,
            retry_after_ms: None,
        }
    }

    fn limited(window_attempt: u32, destination_attempt: u32, retry_after_ms: u64) -> Self {
        Self {
            window_attempt,
            destination_attempt,
            retry_after_ms: Some(retry_after_ms),
        }
    }
}

impl StreamRateAdmission {
    fn not_started() -> Self {
        Self::default()
    }

    fn started(attempt: u32) -> Self {
        Self {
            attempt,
            retry_after_ms: None,
        }
    }

    fn limited(attempt: u32, retry_after_ms: u64) -> Self {
        Self {
            attempt,
            retry_after_ms: Some(retry_after_ms),
        }
    }
}

fn consume_stream_rate_slot(
    window_started_at: &mut Option<DateTime<Utc>>,
    operations_in_window: &mut u64,
    max_per_second: u64,
    now: DateTime<Utc>,
) -> Result<Option<u64>, CoreError> {
    if max_per_second == 0 {
        return Err(CoreError::InvalidCommand {
            reason: "stream rate limit must be positive".into(),
        });
    }
    let elapsed_ms = window_started_at
        .as_ref()
        .map(|started_at| now.signed_duration_since(*started_at).num_milliseconds());
    if let Some(elapsed_ms) = elapsed_ms
        && elapsed_ms < 1_000
        && *operations_in_window >= max_per_second
    {
        let remaining_ms = 1_000i64.saturating_sub(elapsed_ms.max(0));
        return Ok(Some(remaining_ms.max(1) as u64));
    }
    if elapsed_ms.is_none_or(|elapsed_ms| elapsed_ms >= 1_000) {
        *window_started_at = Some(now);
        *operations_in_window = 0;
    }
    *operations_in_window =
        operations_in_window
            .checked_add(1)
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "stream rate counter overflow".into(),
            })?;
    Ok(None)
}

fn parse_stream_configuration(value: &Value) -> Result<StreamConfiguration, CoreError> {
    let configuration: StreamConfiguration =
        StreamConfiguration::deserialize(value).map_err(|_| CoreError::InvalidCommand {
            reason: "invalid persisted stream configuration".into(),
        })?;
    if configuration.schema_version != 1
        || configuration.body.len() > 64
        || serde_json::to_vec(&configuration)
            .map_or(true, |value| value.len() > STREAM_MAX_CONFIGURATION_BYTES)
    {
        return Err(CoreError::InvalidCommand {
            reason: "invalid persisted stream configuration".into(),
        });
    }
    configuration.source.validate()?;
    configuration.destination.validate()?;
    configuration.limits.validate()?;
    Ok(configuration)
}

fn stream_artifact_reference(endpoint: &StreamEndpoint) -> Result<ArtifactRef, CoreError> {
    let reference = endpoint
        .configuration
        .get("artifactRef")
        .cloned()
        .ok_or_else(|| CoreError::InvalidCommand {
            reason: "artifact stream manifest requires artifactRef configuration".into(),
        })?;
    let reference: ArtifactRef =
        serde_json::from_value(reference).map_err(|_| CoreError::InvalidCommand {
            reason: "invalid stream artifact reference".into(),
        })?;
    reference.validate()?;
    Ok(reference)
}

fn parse_effective_limits(value: &Value) -> Result<EffectiveStreamLimits, CoreError> {
    let limits: EffectiveStreamLimits =
        EffectiveStreamLimits::deserialize(value).map_err(|_| CoreError::InvalidCommand {
            reason: "invalid persisted stream limits".into(),
        })?;
    StreamLimits {
        schema_version: 1,
        max_window_bytes: limits.max_window_bytes,
        max_records_per_window: limits.max_records_per_window,
        max_partitions: limits.max_partitions,
        max_in_flight_bytes: limits.max_in_flight_bytes,
        max_in_flight_windows: limits.max_in_flight_windows,
        max_concurrency: limits.max_concurrency,
        max_source_rate_per_second: limits.max_source_rate_per_second,
        max_destination_rate_per_second: limits.max_destination_rate_per_second,
        max_retries: limits.max_retries,
        deadline_ms: limits.deadline_ms,
    }
    .validate()?;
    Ok(limits)
}

fn stream_context(
    context: &NodeContext,
    job: &Job,
    view: &ExecutionView,
    now: DateTime<Utc>,
) -> NodeContext {
    let mut metadata = view.metadata.clone();
    metadata.now = Some(now);
    context.with_execution(&job.execution, &job.invocation_id, &metadata)
}

fn stream_window_metadata(window: &StreamWindow) -> Value {
    json!({
        "deliveryId": window.delivery_id,
        "partitionId": window.partition_id,
        "sequence": window.sequence,
        "cursorBefore": window.cursor_before,
        "cursorAfter": window.cursor_after,
        "payloadReference": window.payload_reference,
        "byteCount": window.byte_count,
        "recordCount": window.record_count,
    })
}

fn provider_result_error(error: StreamProviderError) -> CoreError {
    if error.validate().is_ok() {
        CoreError::Message {
            message: error.to_string(),
        }
    } else {
        CoreError::InvalidCommand {
            reason: "invalid stream provider error".into(),
        }
    }
}

fn stable_stream_key(control_id: &str, purpose: &str, identity: &str) -> String {
    use sha2::{Digest, Sha256};

    let mut hasher = Sha256::new();
    hasher.update(control_id.as_bytes());
    hasher.update([0]);
    hasher.update(purpose.as_bytes());
    hasher.update([0]);
    hasher.update(identity.as_bytes());
    format!("stream-v1:{}", hex::encode(hasher.finalize()))
}

fn parent_node(view: &ExecutionView, run: &StreamRunState) -> NodeDefinition {
    view.definition
        .nodes
        .iter()
        .find(|node| node.id == run.parent_node)
        .cloned()
        .unwrap_or_else(|| NodeDefinition {
            id: run.parent_node.clone(),
            ..NodeDefinition::default()
        })
}

fn coordinator_job(
    view: &ExecutionView,
    run: &StreamRunState,
    now: DateTime<Utc>,
    suffix: &str,
) -> Result<Job, CoreError> {
    let node = parent_node(view, run);
    stream_job(
        view,
        &node,
        &run.control_id,
        &run.parent_invocation_id,
        suffix,
        JobKind::StreamCoordinator {
            control_id: run.control_id.clone(),
        },
        now,
    )
}

fn window_job(
    view: &ExecutionView,
    run: &StreamRunState,
    delivery_id: &str,
    now: DateTime<Utc>,
) -> Result<Job, CoreError> {
    let node = parent_node(view, run);
    stream_job(
        view,
        &node,
        &run.control_id,
        &run.parent_invocation_id,
        &format!("window:{delivery_id}"),
        JobKind::StreamWindow {
            control_id: run.control_id.clone(),
            delivery_id: delivery_id.to_owned(),
        },
        now,
    )
}

fn parent_stream_wake(
    view: &ExecutionView,
    run: &StreamRunState,
    parent: &NodeDefinition,
    now: DateTime<Utc>,
    receipt: Option<Value>,
    error_code: Option<String>,
) -> Result<Job, CoreError> {
    let output = JsonMap::from_iter([(
        "completed".into(),
        json!({
            "mode": run.configuration.get("mode").cloned().unwrap_or(Value::Null),
            "windowsRead": run.windows_read,
            "windowsCommitted": run.windows_committed,
            "windowsAcknowledged": run.windows_acknowledged,
            "windowsFailed": run.windows_failed,
            "bytesProcessed": run.bytes_processed,
            "receipt": receipt,
        }),
    )]);
    let invocation_id = run.parent_invocation_id.clone();
    Ok(Job {
        schema_version: NORMALIZED_SCHEMA_VERSION,
        execution: view.execution.clone(),
        invocation_id: InvocationId::new(&invocation_id)?,
        namespace: view.metadata.namespace.clone(),
        environment: view.metadata.environment.clone(),
        enqueued_at: Some(now),
        generation: view.generation,
        definition_hash: view.definition_hash.clone(),
        transition_id: TransitionId::new(ExecutionView::transition_id(
            &view.execution.execution_id,
            view.generation,
            &invocation_id,
            "stream-resume",
        ))?,
        node: JobNodeRef::try_from(parent)?,
        kind: JobKind::Wake {
            reason: WakeReason::Timer,
            payload: WakePayload {
                control_output: Some(output),
                control_error: error_code.map(|code| format!("stream failed: {code}")),
                ..WakePayload::default()
            },
        },
    })
}

fn active_stream_windows(run: &StreamRunState) -> Result<u32, CoreError> {
    let count = run
        .pending_windows
        .values()
        .filter(|window| window.status != StreamWindowStatus::Failed)
        .count();
    u32::try_from(count).map_err(|_| CoreError::InvalidCommand {
        reason: "stream pending window count overflow".into(),
    })
}

fn available_stream_window_slots(run: &StreamRunState, max_concurrency: u16) -> usize {
    let running = run
        .pending_windows
        .values()
        .filter(|window| window.status == StreamWindowStatus::Running)
        .count();
    usize::from(max_concurrency).saturating_sub(running)
}

pub fn stream_credits(run: &StreamRunState) -> Result<(u32, u64), CoreError> {
    let mut windows = 0u32;
    let mut bytes = 0u64;
    for state in run
        .pending_windows
        .values()
        .filter(|window| window.status != StreamWindowStatus::Failed)
    {
        let window =
            StreamWindow::deserialize(&state.window).map_err(|_| CoreError::InvalidCommand {
                reason: "invalid persisted stream window".into(),
            })?;
        windows = windows
            .checked_add(1)
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "stream pending window count overflow".into(),
            })?;
        bytes = bytes
            .checked_add(window.byte_count)
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "stream bytes in flight overflow".into(),
            })?;
    }
    Ok((windows, bytes))
}

pub fn validate_window_sequence(
    run: &StreamRunState,
    window: &StreamWindow,
) -> Result<(), CoreError> {
    let checkpoint = run.partitions.get(&window.partition_id);
    let previous = run
        .pending_windows
        .values()
        .filter_map(|state| PendingWindowView::deserialize(&state.window).ok())
        .filter(|pending| pending.partition_id == window.partition_id)
        .max_by_key(|pending| pending.sequence);
    if let Some(previous) = previous {
        let expected =
            previous
                .sequence
                .checked_add(1)
                .ok_or_else(|| CoreError::InvalidCommand {
                    reason: "stream partition sequence overflow".into(),
                })?;
        if window.sequence != expected || window.cursor_before != previous.cursor_after {
            return Err(CoreError::InvalidCommand {
                reason: "stream source returned a noncontiguous partition window".into(),
            });
        }
    } else if let Some(checkpoint) = checkpoint
        && let Some(sequence) = checkpoint.acknowledged_sequence
    {
        let expected = sequence
            .checked_add(1)
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "stream partition sequence overflow".into(),
            })?;
        if window.sequence != expected
            || checkpoint
                .cursor_after
                .as_ref()
                .is_some_and(|cursor| cursor != &window.cursor_before)
        {
            return Err(CoreError::InvalidCommand {
                reason: "stream source did not resume from the acknowledged checkpoint".into(),
            });
        }
    }
    Ok(())
}

fn contiguous_acknowledgements(run: &StreamRunState) -> Result<Vec<StreamAckCandidate>, CoreError> {
    let mut partitions =
        CollectionsBTreeMap::<String, Vec<(u64, String, String, StreamWindowStatus)>>::new();
    for (delivery_id, state) in &run.pending_windows {
        let window: StreamWindow =
            StreamWindow::deserialize(&state.window).map_err(|_| CoreError::InvalidCommand {
                reason: "invalid persisted stream window".into(),
            })?;
        partitions
            .entry(window.partition_id.clone())
            .or_default()
            .push((
                window.sequence,
                delivery_id.clone(),
                window.cursor_after,
                state.status,
            ));
    }
    let mut acknowledgements = Vec::new();
    for (partition_id, mut windows) in partitions {
        windows.sort_by_key(|window| window.0);
        let last_acknowledged = run
            .partitions
            .get(&partition_id)
            .and_then(|checkpoint| checkpoint.acknowledged_sequence);
        let mut expected = last_acknowledged.and_then(|value| value.checked_add(1));
        let mut delivery_ids = Vec::new();
        let mut cursor_after = None;
        let mut through_sequence = None;
        for (sequence, delivery_id, cursor, status) in windows {
            if !matches!(
                status,
                StreamWindowStatus::Committed | StreamWindowStatus::AckPending
            ) {
                break;
            }
            if let Some(expected) = expected
                && sequence != expected
            {
                break;
            }
            expected = sequence.checked_add(1);
            through_sequence = Some(sequence);
            cursor_after = Some(cursor);
            delivery_ids.push(delivery_id);
        }
        if let (Some(through_sequence), Some(cursor_after)) = (through_sequence, cursor_after) {
            acknowledgements.push(StreamAckCandidate {
                partition_id,
                through_sequence,
                cursor_after,
                delivery_ids,
            });
        }
    }
    Ok(acknowledgements)
}

fn manifest_covers_acknowledgements(
    run: &StreamRunState,
    acknowledgements: &[StreamAckCandidate],
) -> bool {
    acknowledgements.iter().all(|acknowledgement| {
        acknowledgement.delivery_ids.iter().all(|delivery_id| {
            run.pending_windows
                .get(delivery_id)
                .is_some_and(|window| window.manifest_included)
        })
    })
}

fn resolve_provider_limits(
    effective: &mut EffectiveStreamLimits,
    source: &StreamSourceCapabilities,
    destination: &StreamDestinationCapabilities,
) -> Result<(), CoreError> {
    effective.max_window_bytes = effective
        .max_window_bytes
        .min(source.max_window_bytes)
        .min(destination.max_window_bytes);
    effective.max_records_per_window = effective
        .max_records_per_window
        .min(source.max_records_per_window)
        .min(destination.max_records_per_window);
    if effective.max_window_bytes == 0
        || effective.max_records_per_window == 0
        || effective.max_in_flight_bytes < effective.max_window_bytes
        || u32::from(effective.max_concurrency) > effective.max_in_flight_windows
    {
        return Err(CoreError::InvalidCommand {
            reason: "stream providers cannot satisfy the effective limits".into(),
        });
    }
    effective
        .max_window_bytes
        .checked_mul(u64::from(effective.max_in_flight_windows))
        .ok_or_else(|| CoreError::InvalidCommand {
            reason: "stream in-flight limit overflow".into(),
        })?;
    Ok(())
}

fn stream_job(
    view: &ExecutionView,
    node: &NodeDefinition,
    control_id: &str,
    parent_invocation_id: &str,
    suffix: &str,
    kind: JobKind,
    now: DateTime<Utc>,
) -> Result<Job, CoreError> {
    let invocation_id = format!("{parent_invocation_id}:stream:{control_id}:{suffix}");
    Ok(Job {
        schema_version: NORMALIZED_SCHEMA_VERSION,
        execution: view.execution.clone(),
        invocation_id: InvocationId::new(&invocation_id)?,
        namespace: view.metadata.namespace.clone(),
        environment: view.metadata.environment.clone(),
        enqueued_at: Some(now),
        generation: view.generation,
        definition_hash: view.definition_hash.clone(),
        transition_id: TransitionId::new(ExecutionView::transition_id(
            &view.execution.execution_id,
            view.generation,
            &invocation_id,
            "stream",
        ))?,
        node: JobNodeRef::try_from(node)?,
        kind,
    })
}

#[cfg(test)]
#[path = "stream_tests.rs"]
mod tests;
