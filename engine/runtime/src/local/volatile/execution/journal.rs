#[cfg(any(test, feature = "testing"))]
use super::super::super::fault_injection::FaultBarrier;
use super::super::retained_payload::{CommitSizes, JobPayloadBytes, execution_payload_bytes};
use super::entry_map::AccountedPayload;
use super::*;
#[cfg(any(test, feature = "testing"))]
use crate::contracts::ports::MAX_REPLAY_PAGE_SIZE;
use crate::contracts::ports::{ExecutionDeliveryView, OutboxMessage};
#[cfg(test)]
use std::time::Instant;

#[async_trait]
impl ExecutionJournalStore for VolatileExecutionStore {
    fn capabilities(&self) -> PersistenceCapabilities {
        *self
            .capabilities
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn retained_payload_usage(&self) -> Option<RetainedPayloadUsage> {
        Some(RetainedPayloadUsage {
            current_bytes: u64::try_from(self.retained_payloads.current()).unwrap_or(u64::MAX),
            limit_bytes: self
                .retained_payloads
                .limit()
                .map(|limit| u64::try_from(limit).unwrap_or(u64::MAX)),
        })
    }

    async fn view_revision_matches(
        &self,
        _context: &NodeContext,
        execution: &ExecutionRef,
        revision: i64,
    ) -> Result<bool, CoreError> {
        Ok(self
            .inspect_view(execution, |view| view.revision == revision)
            .unwrap_or(false))
    }

    async fn load(
        &self,
        _context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Option<ExecutionView>, CoreError> {
        self.loads.fetch_add(1, Ordering::Relaxed);
        #[cfg(any(test, feature = "testing"))]
        if _context.execution.invocation_id == "terminal-result-monitor" {
            let mut failures = self
                .injected_load_failures
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if let Some(remaining) = failures.get_mut(execution) {
                *remaining -= 1;
                if *remaining == 0 {
                    failures.remove(execution);
                }
                self.injected_load_failure_count
                    .fetch_add(1, Ordering::Relaxed);
                return Err(CoreError::Store {
                    reason: "fault injected before execution load".into(),
                });
            }
        }
        Ok(self.views.get(execution))
    }

    async fn load_delivery_view(
        &self,
        _context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Option<ExecutionDeliveryView>, CoreError> {
        self.inspect_view(execution, ExecutionDeliveryView::from_view)
            .transpose()
    }

    async fn list_executions(
        &self,
        _context: &NodeContext,
        workflow_id: Option<&str>,
        statuses: &[String],
        limit: usize,
    ) -> Result<Vec<ExecutionView>, CoreError> {
        Ok(self
            .views
            .snapshot()
            .into_iter()
            .filter(|view| {
                workflow_id.is_none_or(|workflow_id| view.metadata.workflow_id == workflow_id)
            })
            .filter(|view| {
                statuses.is_empty()
                    || statuses
                        .iter()
                        .any(|status| status == &view.status.to_string())
            })
            .take(limit)
            .collect())
    }

    async fn active_execution_pins_for_package(
        &self,
        package_id: &str,
        version: &str,
        target_triple: &str,
        artifact_digest: &str,
    ) -> Result<Vec<ExecutionRef>, CoreError> {
        let mut executions = Vec::new();
        self.views.for_each(|view| {
            if view.status.is_terminal() {
                return;
            }
            if view.pins.packages.get(package_id).is_some_and(|pin| {
                pin.version == "1"
                    || (pin.version == version
                        && pin.target_triple.as_deref() == Some(target_triple)
                        && pin.artifact_digest == artifact_digest)
            }) {
                executions.push(view.execution.clone());
            }
        });
        Ok(executions)
    }

    async fn start(
        &self,
        context: &NodeContext,
        mut request: StartRequest,
    ) -> Result<InvocationReceipt, CoreError> {
        #[cfg(any(test, feature = "testing"))]
        let start_metadata_now = request.view.metadata.now;
        for job in &mut request.jobs {
            if job.enqueued_at.is_none() {
                job.enqueued_at = Some(context.now());
            }
        }
        let execution = request.view.execution.clone();
        let idempotency_key = request
            .idempotency
            .key()
            .map(|key| key.as_str().to_string());
        let may_create = {
            #[cfg(test)]
            let wait_started = Instant::now();
            let idempotency = self
                .idempotency
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            #[cfg(test)]
            let wait = wait_started.elapsed();
            #[cfg(test)]
            let acquired_at = Instant::now();
            let receipt = idempotency_key
                .as_ref()
                .and_then(|key| idempotency.get(key));
            let may_create = !self.views.contains_key(&execution)
                && receipt.is_none_or(|receipt| !self.views.contains_key(&receipt.execution));
            #[cfg(test)]
            {
                let hold = acquired_at.elapsed();
                drop(idempotency);
                self.start_admission_lock_samples.record(wait, hold);
            }
            may_create
        };
        let start_reservation = if may_create {
            if let Some(queue) = &self.queue {
                Some(
                    queue
                        .reserve_start_jobs(context, request.jobs.len())
                        .await?,
                )
            } else {
                None
            }
        } else {
            None
        };
        let start_job_payload_bytes = start_reservation
            .as_ref()
            .map(|_| JobPayloadBytes::for_jobs(&request.jobs));
        let premeasured_view_payload_bytes =
            may_create.then(|| execution_payload_bytes(&request.view));
        let (execution, view, outcome, budget_reservation) = {
            #[cfg(test)]
            let wait_started = Instant::now();
            let mut idempotency = self
                .idempotency
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            #[cfg(test)]
            let wait = wait_started.elapsed();
            #[cfg(test)]
            let acquired_at = Instant::now();
            let receipt = idempotency_key
                .as_ref()
                .and_then(|key| idempotency.get(key).cloned());
            let existing = self
                .views
                .get(&execution)
                .map(|view| (execution.clone(), view))
                .or_else(|| {
                    receipt.as_ref().and_then(|receipt| {
                        self.views
                            .get(&receipt.execution)
                            .map(|view| (receipt.execution.clone(), view))
                    })
                });
            let result = if let Some((existing_execution, existing)) = existing {
                #[cfg(any(test, feature = "testing"))]
                if let Some(bytes) = premeasured_view_payload_bytes {
                    self.premeasured_start_view_bytes_wasted
                        .fetch_add(bytes, Ordering::Relaxed);
                }
                let outcome = match (receipt, request.fingerprint.as_ref()) {
                    (Some(receipt), Some(fingerprint))
                        if idempotency_key.is_some()
                            && receipt.execution == existing_execution
                            && &receipt.fingerprint != fingerprint =>
                    {
                        InvocationOutcome::Conflict {
                            existing: receipt.fingerprint,
                        }
                    }
                    _ => InvocationOutcome::Deduplicated,
                };
                (existing_execution, existing, outcome, None)
            } else {
                if let Some(key) = idempotency_key.as_ref()
                    && let Some(previous) = idempotency.remove(key)
                    && let Some(keys) = self
                        .idempotency_by_execution
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .get_mut(&previous.execution)
                {
                    keys.remove(key);
                }
                let view_payload_bytes = premeasured_view_payload_bytes
                    .unwrap_or_else(|| execution_payload_bytes(&request.view));
                let payload_bytes = view_payload_bytes.saturating_add(
                    start_job_payload_bytes
                        .as_ref()
                        .map_or(0, JobPayloadBytes::total),
                );
                let budget_reservation = self.retained_payloads.reserve(payload_bytes)?;
                let (view, created) = self
                    .views
                    .with_accounted_entry(&execution, true, move |stored, mut accounted| {
                        if let Some(view) = stored {
                            (view.clone(), false)
                        } else {
                            *stored = Some(request.view.clone());
                            accounted.set(view_payload_bytes);
                            (request.view, true)
                        }
                    })
                    .ok_or(CoreError::ExecutionConflict)?;
                #[cfg(any(test, feature = "testing"))]
                if !created && let Some(bytes) = premeasured_view_payload_bytes {
                    self.premeasured_start_view_bytes_wasted
                        .fetch_add(bytes, Ordering::Relaxed);
                }
                if let Some(key) = idempotency_key
                    && created
                    && let Some(fingerprint) = request.fingerprint.clone()
                {
                    idempotency.insert(
                        key.clone(),
                        VolatileIdempotencyReceipt {
                            execution: execution.clone(),
                            fingerprint,
                        },
                    );
                    self.idempotency_by_execution
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .entry(execution.clone())
                        .or_default()
                        .insert(key);
                }
                let outcome = if created {
                    InvocationOutcome::Created
                } else {
                    InvocationOutcome::Deduplicated
                };
                if created {
                    (execution.clone(), view, outcome, Some(budget_reservation))
                } else {
                    drop(budget_reservation);
                    (execution.clone(), view, outcome, None)
                }
            };
            #[cfg(test)]
            {
                let hold = acquired_at.elapsed();
                drop(idempotency);
                self.start_admission_lock_samples.record(wait, hold);
            }
            result
        };
        if matches!(outcome, InvocationOutcome::Created)
            && let Some(link) = request.restart.clone()
        {
            let key = (link.restarted_from.clone(), view.generation);
            let restarted_execution = link.restarted_execution.clone();
            self.restart_links
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(key.clone(), link);
            self.restart_links_by_restarted
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .entry(restarted_execution)
                .or_default()
                .insert(key);
        }
        #[cfg(any(test, feature = "testing"))]
        if matches!(outcome, InvocationOutcome::Created) {
            self.events
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .entry(execution.clone())
                .or_default()
                .push(ExecutionEvent {
                    event_schema_version: EVENT_SCHEMA_VERSION,
                    sequence: 0,
                    transition_id: format!("start:{execution}"),
                    execution: execution.clone(),
                    generation: view.generation,
                    revision: view.revision,
                    kind: "execution_started".into(),
                    at: start_metadata_now.unwrap_or_else(|| context.now()),
                    before: None,
                    after: Arc::new(view.clone()),
                    cause: None,
                    error: None,
                    migration: None,
                });
        }
        if matches!(outcome, InvocationOutcome::Created) {
            if let Some(reservation) = start_reservation {
                let payload_bytes = start_job_payload_bytes.unwrap_or_default();
                reservation.commit_accounted(context, request.jobs, &payload_bytes);
                if let Some(reservation) = budget_reservation {
                    reservation.commit();
                }
            } else {
                if let Some(reservation) = budget_reservation {
                    reservation.commit();
                }
                self.enqueue_jobs(context, request.jobs).await?;
            }
        }
        Ok(InvocationReceipt {
            execution,
            outcome,
            view,
        })
    }

    async fn commit(
        &self,
        context: &NodeContext,
        transition: NormalizedTransition<()>,
    ) -> Result<TransitionCommit, CoreError> {
        let NormalizedTransition {
            transition_id,
            execution,
            invocation_id,
            fencing_token,
            engine_instance_id,
            engine_epoch,
            view,
            jobs,
            events,
            state_mutation,
            ..
        } = transition;
        let mut delta = self
            .views
            .inspect(&execution, |before| {
                TransitionDelta::from_transition(
                    before,
                    &view,
                    transition_id,
                    execution.clone(),
                    invocation_id,
                    fencing_token,
                    state_mutation,
                )
            })
            .ok_or(CoreError::ExecutionNotFound)??;
        delta.engine_instance_id = engine_instance_id;
        delta.engine_epoch = engine_epoch;
        self.commit_delta(
            context,
            delta,
            Effects {
                jobs,
                events,
                outbox: Vec::new(),
                flow_control_releases: Vec::new(),
            },
        )
        .await
    }

    async fn commit_delta(
        &self,
        context: &NodeContext,
        mut delta: TransitionDelta,
        effects: Effects,
    ) -> Result<TransitionCommit, CoreError> {
        self.commit_attempts.fetch_add(1, Ordering::Relaxed);
        #[cfg(any(test, feature = "testing"))]
        if let Some(injector) = self
            .fault_injector
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
        {
            injector
                .hit(FaultBarrier::BeforeCommitDelta)
                .map_err(|error| CoreError::Store {
                    reason: error.to_string(),
                })?;
        }
        if self.commit_conflicts.load(Ordering::Relaxed) > 0
            && self.commit_conflicts.fetch_sub(1, Ordering::Relaxed) > 0
        {
            self.observed_commit_conflicts
                .fetch_add(1, Ordering::Relaxed);
            return Err(CoreError::ExecutionConflict);
        }
        let fencing = match (
            delta.engine_instance_id.as_deref(),
            delta.engine_epoch,
            delta.fencing_token.as_ref(),
        ) {
            (Some(instance), Some(epoch), Some(token)) => {
                Some((instance.to_owned(), epoch, token.clone()))
            }
            _ => None,
        };
        let execution = delta.execution.clone();
        let invocation_id = delta.invocation_id.clone().unwrap_or_default();
        let commit_now = delta.projection.now;
        let mut commit_view = |stored: &mut Option<ExecutionView>,
                               mut accounted: AccountedPayload<'_>| {
            let before = stored.as_ref().ok_or(CoreError::ExecutionNotFound)?;
            let mut receipts = delta
                .control_receipt
                .as_ref()
                .map(|_| {
                    self.control_receipts.lock().map_err(|_| CoreError::Store {
                        reason: "control receipt lock is poisoned".into(),
                    })
                })
                .transpose()?;
            if let Some(commit) = &delta.control_receipt {
                commit.validate(&delta.execution)?;
                if let Some(VolatileControlReceiptEntry::Receipt(record)) = receipts
                    .as_ref()
                    .and_then(|receipts| receipts.get(&commit.claim.identity.execution))
                    .and_then(|records| records.get(&commit.claim.identity))
                {
                    let applied_revision = delta
                        .expected_revision
                        .checked_add(1)
                        .ok_or(CoreError::ExecutionConflict)?;
                    if record.fingerprint != commit.claim.fingerprint
                        || record.receipt != commit.receipt_template
                        || record.applied_revision != Some(applied_revision)
                        || before.revision < applied_revision
                    {
                        return Err(CoreError::ExecutionConflict);
                    }
                    #[cfg(any(test, feature = "testing"))]
                    if !self
                        .events
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .get(&delta.execution)
                        .is_some_and(|events| {
                            events.iter().any(|event| {
                                event.transition_id == delta.transition_id
                                    && event.revision == applied_revision
                            })
                        })
                    {
                        return Err(CoreError::ExecutionConflict);
                    }
                    return Ok(TransitionCommit {
                        view: before.clone(),
                        committed: false,
                    });
                }
            }
            if before.revision != delta.expected_revision {
                return Err(CoreError::ExecutionConflict);
            }
            delta.validate_materialization(before)?;

            let receipt_record = if let Some(commit) = &delta.control_receipt {
                let receipts = receipts.as_ref().ok_or_else(|| CoreError::Store {
                    reason: "control receipt transaction lock is missing".into(),
                })?;
                let Some(VolatileControlReceiptEntry::Claim(active)) = receipts
                    .get(&commit.claim.identity.execution)
                    .and_then(|records| records.get(&commit.claim.identity))
                else {
                    return Err(CoreError::InvalidFencing);
                };
                if active.fingerprint != commit.claim.fingerprint
                    || active.owner_id != commit.claim.owner_id
                    || active.fence != commit.claim.fence
                    || active.expires_at <= Utc::now()
                {
                    return Err(CoreError::InvalidFencing);
                }
                let record = ControlReceiptRecord {
                    fingerprint: commit.claim.fingerprint.clone(),
                    receipt: commit.receipt_template.clone(),
                    applied_revision: Some(delta.revision),
                    applied_at: Some(delta.projection.now),
                };
                record.validate()?;
                Some((commit.claim.identity.clone(), record))
            } else {
                None
            };
            if let Some(mutation) = delta.state_mutation.as_ref()
                && let Some(state_store) = self
                    .state_store
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .as_ref()
            {
                state_store
                    .apply_mutation(mutation.clone())
                    .map_err(|error| mutation.commit_error(error))?;
            }
            #[cfg(any(test, feature = "testing"))]
            let before_for_event = before.clone();
            let before = stored.take().ok_or(CoreError::ExecutionNotFound)?;
            let commit_sizes = CommitSizes::before(accounted.sizes(), &before, &delta.projection);
            let view = match delta.materialize_owned_recoverable_move(before) {
                Ok(view) => view,
                Err((before, error)) => {
                    *stored = Some(before);
                    return Err(error);
                }
            };
            let (next_payload_bytes, next_sizes) = commit_sizes.after(&view);
            *stored = Some(view.clone());
            self.retained_payloads
                .replace(accounted.bytes(), next_payload_bytes);
            accounted.set_with_sizes(next_payload_bytes, next_sizes);
            #[cfg(any(test, feature = "testing"))]
            {
                let mut events = self.events.lock().unwrap_or_else(PoisonError::into_inner);
                let sequence = events
                    .get(&delta.execution)
                    .map_or(0, |events| events.len() as u64);
                events
                    .entry(delta.execution.clone())
                    .or_default()
                    .push(ExecutionEvent {
                        event_schema_version: EVENT_SCHEMA_VERSION,
                        sequence,
                        transition_id: delta.transition_id.clone(),
                        execution: delta.execution.clone(),
                        generation: view.generation,
                        revision: view.revision,
                        kind: "transition".into(),
                        at: Utc::now(),
                        before: Some(Arc::new(before_for_event)),
                        after: Arc::new(view.clone()),
                        cause: None,
                        error: None,
                        migration: None,
                    });
            }
            if let (Some((identity, record)), Some(receipts)) = (receipt_record, &mut receipts) {
                receipts
                    .entry(identity.execution.clone())
                    .or_default()
                    .insert(identity, VolatileControlReceiptEntry::Receipt(record));
            }
            Ok(TransitionCommit {
                view,
                committed: true,
            })
        };
        let committed = if let Some((engine_instance_id, engine_epoch, fencing_token)) = fencing {
            self.claims
                .with_execution(&execution, false, |claims| {
                    let current = claims
                        .get(&invocation_id)
                        .ok_or(CoreError::InvalidFencing)?;
                    if current.engine_instance_id.as_deref() != Some(engine_instance_id.as_str())
                        || current.engine_epoch != Some(engine_epoch)
                        || current.fencing_token != fencing_token
                        || current.expires_at <= commit_now
                    {
                        return Err(CoreError::InvalidFencing);
                    }
                    self.views
                        .with_accounted_entry(&execution, false, &mut commit_view)
                        .ok_or(CoreError::ExecutionNotFound)?
                })
                .ok_or(CoreError::InvalidFencing)??
        } else {
            self.views
                .with_accounted_entry(&execution, false, &mut commit_view)
                .ok_or(CoreError::ExecutionNotFound)??
        };
        if !committed.committed {
            return Ok(committed);
        }
        if !effects.flow_control_releases.is_empty() {
            self.flow_control_releases
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .extend(effects.flow_control_releases.into_iter().map(|release| {
                    (
                        (release.execution, release.transition_id),
                        VolatileFlowControlRelease {
                            created_at: delta.projection.now,
                            leased_until: None,
                            acknowledged: false,
                        },
                    )
                }));
        }
        #[cfg(any(test, feature = "testing"))]
        if let Some(injector) = self
            .fault_injector
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
        {
            injector
                .hit(FaultBarrier::AfterCommitDelta)
                .map_err(|error| CoreError::Store {
                    reason: error.to_string(),
                })?;
        }
        let mut jobs = effects.jobs;
        jobs.extend(
            effects
                .outbox
                .into_iter()
                .map(OutboxMessage::into_job)
                .collect::<Result<Vec<_>, _>>()?,
        );
        self.enqueue_jobs(context, jobs).await?;
        self.successful_commits.fetch_add(1, Ordering::Relaxed);
        Ok(committed)
    }

    async fn last_successful_execution(
        &self,
        workflow_id: &str,
        from: DateTime<Utc>,
        until: DateTime<Utc>,
    ) -> Result<Option<SuccessfulExecutionRef>, CoreError> {
        let mut latest = None;
        self.views.for_each(|view| {
            let Some(finished_at) = view.finished_at else {
                return;
            };
            if view.execution.execution_id.as_ref() == workflow_id
                && view.status == WorkflowStatus::Succeeded
                && finished_at >= from
                && finished_at <= until
                && latest
                    .as_ref()
                    .is_none_or(|current: &SuccessfulExecutionRef| {
                        finished_at > current.finished_at
                    })
            {
                latest = Some(SuccessfulExecutionRef {
                    execution: view.execution.clone(),
                    finished_at,
                    fully_skipped: false,
                });
            }
        });
        Ok(latest)
    }

    async fn replay_events(
        &self,
        _context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Vec<ExecutionEvent>, CoreError> {
        #[cfg(not(any(test, feature = "testing")))]
        {
            let _ = execution;
            Err(CoreError::HistoryNotRetained {
                operation: "ExportReplay".into(),
            })
        }
        #[cfg(any(test, feature = "testing"))]
        {
            Ok(self
                .events
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(execution)
                .cloned()
                .unwrap_or_default())
        }
    }

    async fn replay_events_page(
        &self,
        _context: &NodeContext,
        execution: &ExecutionRef,
        after_sequence: Option<u64>,
        limit: usize,
    ) -> Result<ExecutionEventPage, CoreError> {
        #[cfg(not(any(test, feature = "testing")))]
        {
            let _ = (execution, after_sequence, limit);
            Err(CoreError::HistoryNotRetained {
                operation: "ListTimeline".into(),
            })
        }
        #[cfg(any(test, feature = "testing"))]
        {
            let events = self.events.lock().unwrap_or_else(PoisonError::into_inner);
            let retained = events.get(execution).map(Vec::as_slice).unwrap_or_default();
            let start = after_sequence.map_or(0, |sequence| {
                retained.partition_point(|event| event.sequence <= sequence)
            });
            let page = retained
                .iter()
                .skip(start)
                .take(limit.min(MAX_REPLAY_PAGE_SIZE))
                .cloned()
                .collect::<Vec<_>>();
            Ok(ExecutionEventPage {
                next_sequence: page.last().map(|event| event.sequence),
                events: page,
                available_from: Some(0),
            })
        }
    }

    async fn commit_batch(
        &self,
        context: &NodeContext,
        transitions: Vec<NormalizedTransition<()>>,
    ) -> Vec<BatchCommitResult> {
        let mut results = Vec::with_capacity(transitions.len());
        for transition in transitions {
            let transition_id = transition.transition_id.clone();
            results.push(BatchCommitResult {
                transition_id,
                outcome: self.commit(context, transition).await,
            });
        }
        results
    }
}
