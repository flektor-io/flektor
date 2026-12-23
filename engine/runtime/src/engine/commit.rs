use crate::contracts::platform::MonotonicInstant;
use crate::contracts::ports::{
    ControlReceiptClaim, ControlReceiptCommit, ControlReceiptIdentity,
    DEFAULT_EXECUTION_SCAN_PAGE_SIZE, ExecutionScanCursor, FlowControlStorePort,
    WorkflowCircuitBreakerMode,
};
use crate::domain::utils::CanonicalJson;
use crate::engine::boxed::boxed;
use crate::engine::chain::ChainState;
use crate::engine::{Engine, lifecycle_outcome_value};
use crate::telemetry::Metrics;
use crate::workflow_circuit_breaker::classify_workflow_circuit_outcome;
use futures::FutureExt;

struct PersistStage(MonotonicInstant);

impl Drop for PersistStage {
    fn drop(&mut self) {
        Metrics::persist_observed(self.0.elapsed());
    }
}

use crate::config::{
    CasRetryPolicyConfig, DEFAULT_CAS_BASE_DELAY_MS, DEFAULT_CAS_MAX_ATTEMPTS,
    DEFAULT_CAS_MAX_DELAY_MS,
};
use crate::domain::state;
use crate::engine::wiring::{artifact_refs_in_snapshot, attach_artifact_provenance};
use crate::engine::{
    ArtifactOwner, BTreeSet, CoreError, Digest, Duration, Effects, ExecutionRef, ExecutionView,
    Future, NodeContext, OnceLock, ReleaseFlowControl, Sha256, TransitionDelta, Txn, TxnMutation,
    TxnOutcome, WorkflowStatus,
};
use rand::{Rng, RngExt};
use std::sync::{Arc, RwLock};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct CasRetryPolicy {
    pub(crate) max_attempts: usize,
    pub(crate) base_delay: Duration,
    pub(crate) max_delay: Duration,
}

impl Default for CasRetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: DEFAULT_CAS_MAX_ATTEMPTS,
            base_delay: Duration::from_millis(DEFAULT_CAS_BASE_DELAY_MS),
            max_delay: Duration::from_millis(DEFAULT_CAS_MAX_DELAY_MS),
        }
    }
}

static CAS_RETRY_POLICY: OnceLock<RwLock<CasRetryPolicy>> = OnceLock::new();

pub(crate) const FLOW_CONTROL_RELEASE_SCAN_LIMIT: usize = 1024;
const FLOW_CONTROL_RELEASE_LEASE: Duration = Duration::from_secs(30);

fn validate_control_expected_revision(
    expected_revision: i64,
    actual_revision: i64,
) -> Result<(), CoreError> {
    if expected_revision == actual_revision {
        Ok(())
    } else {
        Err(CoreError::ExecutionConflict)
    }
}

fn control_transition_id(
    identity: &ControlReceiptIdentity,
    fingerprint: &str,
) -> Result<String, CoreError> {
    let canonical = CanonicalJson::canonicalize(&serde_json::json!({
        "schemaVersion": 1,
        "identity": identity,
        "fingerprint": fingerprint,
    }));
    let bytes = serde_json::to_vec(&canonical).map_err(|error| CoreError::InvalidCommand {
        reason: error.to_string(),
    })?;
    let mut digest = Sha256::new();
    digest.update(b"flektor.control-transition.v1\0");
    digest.update(bytes);
    Ok(format!("tr_{}", hex::encode(digest.finalize())))
}

fn next_cas_delay<R: Rng + ?Sized>(
    base_delay: Duration,
    max_delay: Duration,
    previous_delay: Duration,
    rng: &mut R,
) -> Duration {
    let base_nanos = base_delay.as_nanos();
    let max_nanos = max_delay.as_nanos();
    let upper_nanos = previous_delay
        .as_nanos()
        .saturating_mul(3)
        .min(max_nanos)
        .max(base_nanos);
    let nanos = if upper_nanos <= base_nanos {
        base_nanos
    } else {
        rng.random_range(base_nanos..=upper_nanos)
    };
    let nanos = nanos.min(Duration::MAX.as_nanos());
    Duration::new(
        (nanos / 1_000_000_000) as u64,
        (nanos % 1_000_000_000) as u32,
    )
}

pub(crate) fn configure_cas_retry_policy(config: &CasRetryPolicyConfig) {
    let policy = CasRetryPolicy {
        max_attempts: config.max_attempts,
        base_delay: Duration::from_millis(config.base_delay_ms),
        max_delay: Duration::from_millis(config.max_delay_ms),
    };
    let lock = CAS_RETRY_POLICY.get_or_init(|| RwLock::new(CasRetryPolicy::default()));
    if let Ok(mut current) = lock.write() {
        *current = policy;
    }
}

pub(crate) fn cas_retry_policy() -> CasRetryPolicy {
    CAS_RETRY_POLICY
        .get_or_init(|| RwLock::new(CasRetryPolicy::default()))
        .read()
        .map(|policy| *policy)
        .unwrap_or_default()
}

impl Engine {
    pub(crate) fn record_workflow_circuit_breaker(
        &self,
        context: &NodeContext,
        view: &ExecutionView,
    ) {
        let Some(record) = view.workflow_circuit_admission.as_ref() else {
            return;
        };
        let mode = record.admission.mode;
        if mode == WorkflowCircuitBreakerMode::None {
            return;
        }
        let Some(policy) = view.definition.workflow.policies.circuit_breaker.clone() else {
            return;
        };
        let Some(store) = self.ports.workflow_circuit_breaker.clone() else {
            Metrics::workflow_circuit_store_error();
            tracing::warn!("workflow circuit breaker terminal recording has no configured store");
            return;
        };
        let outcome = lifecycle_outcome_value(view, self.clock.now());
        let failed = classify_workflow_circuit_outcome(view, &policy, outcome);
        let key_hash = record.key_hash.clone();
        let context = context.with_execution(&view.execution, "", &view.metadata);
        let execution_platform = Arc::clone(&self.execution_platform);
        let task = async move {
            match store
                .record(&context, &key_hash, mode, failed, &policy)
                .await
            {
                Ok(Some(_)) | Ok(None) => {}
                Err(_) => {
                    Metrics::workflow_circuit_store_error();
                    tracing::warn!("workflow circuit breaker terminal recording failed");
                }
            }
        }
        .boxed();
        let _task_handle = execution_platform.spawn(task);
    }

    pub(crate) fn context_at_transition(&self, context: &NodeContext) -> NodeContext {
        let mut transition_context = context.clone();
        transition_context.execution.now = Some(self.clock.now());
        transition_context
    }

    pub(crate) async fn commit_with_lane<T, F, Fut>(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        mut mutate: F,
    ) -> Result<Txn<T>, CoreError>
    where
        F: FnMut(ExecutionView) -> Fut,
        Fut: Future<Output = Result<TxnOutcome<T>, CoreError>>,
    {
        if ChainState::collecting() {
            return self.collect_in_chain(context, execution, mutate).await;
        }
        let persist_started = MonotonicInstant::now();
        let _persist_stage = PersistStage(persist_started);
        let policy = cas_retry_policy();
        let mut previous_delay = policy.base_delay;
        let transition_now = context.execution.now.unwrap_or_else(|| self.clock.now());
        for attempt in 0..policy.max_attempts {
            let lane_started = MonotonicInstant::now();
            let _lane = self.lane_registry.acquire(&execution.execution_id).await?;
            Metrics::lane_wait_observed(lane_started.elapsed());

            let load_started = MonotonicInstant::now();
            let current = self
                .store
                .load(context, execution)
                .await?
                .ok_or(CoreError::ExecutionNotFound)?;
            Metrics::store_load_observed(
                load_started.elapsed(),
                current.timeline.len(),
                current.nodes.len(),
            );
            Metrics::commit_load_observed(load_started.elapsed());

            let transition_started = MonotonicInstant::now();
            let mut current = current;
            if let Some(receipt) = &context.control_receipt {
                validate_control_expected_revision(receipt.expected_revision, current.revision)?;
            }
            current.metadata.now = Some(transition_now);
            let transition_base = current.clone();
            let was_terminal = transition_base.status.is_terminal();
            Metrics::view_cloned(current.timeline.len());
            let mutation = mutate(current).await?;
            Metrics::transition_observed(transition_started.elapsed());
            let outcome = match mutation {
                TxnOutcome::Noop { snapshot, value } => Some(Txn {
                    snapshot: *snapshot,
                    value,
                    committed: false,
                }),
                TxnOutcome::Commit(mutation) => {
                    self.commit_mutation(context, execution, *mutation, transition_base)
                        .await?
                }
            };
            if let Some(txn) = outcome {
                let became_terminal = !was_terminal && txn.snapshot.status.is_terminal();
                drop(_lane);
                if became_terminal {
                    self.record_workflow_circuit_breaker(context, &txn.snapshot);
                    boxed(|| self.schedule_defers(context, &txn.snapshot)).await?;
                }
                return Ok(txn);
            }
            Metrics::cas_retry();
            Metrics::working_set_abort_observed();
            if attempt + 1 < policy.max_attempts && !policy.max_delay.is_zero() {
                let delay = {
                    let mut rng = rand::rng();
                    next_cas_delay(
                        policy.base_delay,
                        policy.max_delay,
                        previous_delay,
                        &mut rng,
                    )
                };
                previous_delay = delay;
                self.execution_platform.sleep(delay).await;
            }
            continue;
        }
        Err(CoreError::ExecutionConflict)
    }

    async fn collect_in_chain<T, F, Fut>(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        mut mutate: F,
    ) -> Result<Txn<T>, CoreError>
    where
        F: FnMut(ExecutionView) -> Fut,
        Fut: Future<Output = Result<TxnOutcome<T>, CoreError>>,
    {
        let transition_now = context.execution.now.unwrap_or_else(|| self.clock.now());
        let mut current = match ChainState::take_current() {
            Some(view) => view,
            None => self
                .store
                .load(context, execution)
                .await?
                .ok_or(CoreError::ExecutionNotFound)?,
        };
        current.metadata.now = Some(transition_now);
        let transition_base = current.clone();
        match mutate(current).await? {
            TxnOutcome::Noop { snapshot, value } => {
                ChainState::with(|state| state.current = Some((*snapshot).clone()));
                Ok(Txn {
                    snapshot: *snapshot,
                    value,
                    committed: false,
                })
            }
            TxnOutcome::Commit(mutation) => self
                .commit_mutation(context, execution, *mutation, transition_base)
                .await?
                .ok_or(CoreError::ExecutionConflict),
        }
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: legacy incident invocation id is non-empty."
    )]
    async fn commit_mutation<T>(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        mutation: TxnMutation<T>,
        transition_base: ExecutionView,
    ) -> Result<Option<Txn<T>>, CoreError> {
        if let Some(receipt) = &context.control_receipt {
            validate_control_expected_revision(
                receipt.expected_revision,
                mutation.expected_revision,
            )?;
        }
        if let Err(error) = self.require_current_membership_for_commit().await {
            Metrics::engine_fencing_rejection("membership");
            return Err(error);
        }
        let mut snapshot = mutation.snapshot;
        if snapshot.timeline.len() < transition_base.timeline.len() {
            return Err(CoreError::ExecutionConflict);
        }
        let transition_id =
            u64::try_from(snapshot.revision).map_err(|_| CoreError::ExecutionConflict)?;
        let timeline_append = snapshot.timeline[transition_base.timeline.len()..].to_vec();
        let legacy_invocation_id = format!("{}:legacy", snapshot.execution.execution_id);
        let invocation_id = [
            snapshot.metadata.invocation_id.as_str(),
            context.execution.invocation_id.as_str(),
            legacy_invocation_id.as_str(),
        ]
        .into_iter()
        .find(|invocation_id| !invocation_id.is_empty())
        .expect("legacy incident invocation id is non-empty");
        let existing_incidents = if snapshot.incidents.is_empty()
            && transition_base.incidents.is_empty()
            && transition_base.timeline.has_incident_candidates()
        {
            state::derive_from_timeline(
                &transition_base.execution.execution_id,
                invocation_id,
                &transition_base.timeline,
                &transition_base.nodes,
            )
            .map_err(|error| CoreError::InvalidCommand {
                reason: error.into(),
            })?
        } else {
            snapshot.incidents.clone()
        };
        snapshot.validate_incidents()?;
        snapshot.incidents = state::reconcile_incidents(
            &snapshot.execution.execution_id,
            invocation_id,
            &timeline_append,
            &snapshot.nodes,
            &existing_incidents,
            transition_id,
        )
        .map_err(|error| CoreError::InvalidCommand {
            reason: error.into(),
        })?;
        snapshot.validate_incidents()?;
        if snapshot.status.is_terminal() && snapshot.retention.is_none() {
            let policy =
                self.ports
                    .retention
                    .clone()
                    .normalize()
                    .map_err(|error| CoreError::Message {
                        message: error.to_string(),
                    })?;
            if let Some(finished_at) = snapshot.finished_at {
                snapshot.retention = Some(policy.marks_at(finished_at));
            }
        }
        if !artifact_refs_in_snapshot(&snapshot).is_empty() {
            let store = self.execution_ports()?.artifact_store().ok_or_else(|| {
                CoreError::AdapterNotConfigured {
                    adapter: "durable artifact output requires an ArtifactStorePort".into(),
                }
            })?;
            attach_artifact_provenance(store, context, &mut snapshot).await?;
        }
        self.offload_snapshot(context, &mut snapshot).await?;
        let transition = if let Some(receipt) = &context.control_receipt {
            let identity = ControlReceiptIdentity {
                scope: receipt.scope.clone(),
                execution: receipt.execution.clone(),
                command_id: receipt.command_id.clone(),
            };
            control_transition_id(&identity, &receipt.fingerprint)?
        } else {
            ExecutionView::transition_id(
                &execution.execution_id,
                snapshot.generation,
                &context.execution.invocation_id,
                &format!(
                    "{}:{}:{}",
                    mutation.write.label(),
                    snapshot.status,
                    mutation.expected_revision
                ),
            )
        };
        let chain_fence =
            ChainState::with(|state| (state.head_invocation.clone(), state.claim.clone()));
        let invocation_id = match &chain_fence {
            Some((head, _)) => Some(head.clone()),
            None => (!context.execution.invocation_id.is_empty())
                .then(|| context.execution.invocation_id.clone()),
        };
        let claim_key = (
            execution.execution_id.to_string(),
            context.execution.invocation_id.clone(),
        );
        let ownership = match &chain_fence {
            Some((_, claim)) => Some((
                claim.owner_id.clone(),
                claim.engine_instance_id.clone(),
                claim.engine_epoch,
                claim.fencing_token.clone(),
            )),
            None => self
                .active_claims
                .with(&claim_key, |claims| {
                    claims.get(&claim_key).map(|claim| {
                        (
                            claim.owner_id.clone(),
                            claim.engine_instance_id.clone(),
                            claim.engine_epoch,
                            claim.fencing_token.clone(),
                        )
                    })
                })
                .ok()
                .flatten(),
        };
        let fencing_token = ownership.as_ref().map(|ownership| ownership.3.clone());

        // Lifecycle writes may be unclaimed; every other durable mutation must
        // prove current invocation ownership so a stale worker cannot commit.
        if mutation.write.requires_fencing() && (invocation_id.is_none() || fencing_token.is_none())
        {
            return Err(CoreError::Store {
                reason: format!(
                    "commit {} sobre {} sin claim: una escritura que no es de ciclo de \
                 vida necesita invocation_id y token de fencing",
                    mutation.write.label(),
                    execution.canonical()
                ),
            });
        }

        let started = MonotonicInstant::now();
        let state_mutation = mutation.state_mutation.clone();
        let delta_started = MonotonicInstant::now();
        let mut delta = TransitionDelta::from_transition(
            &transition_base,
            &snapshot,
            transition.clone(),
            execution.clone(),
            invocation_id,
            fencing_token,
            state_mutation,
        )?;
        drop(transition_base);
        if let Some(receipt) = &context.control_receipt {
            let commit = ControlReceiptCommit {
                claim: ControlReceiptClaim {
                    identity: ControlReceiptIdentity {
                        scope: receipt.scope.clone(),
                        execution: receipt.execution.clone(),
                        command_id: receipt.command_id.clone(),
                    },
                    fingerprint: receipt.fingerprint.clone(),
                    owner_id: receipt.owner_id.clone(),
                    fence: receipt.fence,
                    expires_at: receipt.expires_at,
                },
                receipt_template: receipt.receipt_template.clone(),
            };
            commit.validate(execution)?;
            delta.control_receipt = Some(commit);
        }
        if let Some((claim_owner_id, engine_instance_id, engine_epoch, _)) = ownership {
            delta.claim_owner_id = Some(claim_owner_id);
            delta.engine_instance_id = engine_instance_id;
            delta.engine_epoch = engine_epoch;
        }
        Metrics::delta_build_observed(delta_started.elapsed());
        let flow_control_releases = if snapshot.status.is_terminal()
            && self.ports.flow_control.is_some()
            && self.store.supports_flow_control_release_recovery()
        {
            vec![ReleaseFlowControl {
                execution: execution.clone(),
                transition_id: transition.clone(),
            }]
        } else {
            Vec::new()
        };
        let effects = Effects {
            jobs: mutation.jobs,
            flow_control_releases,
            ..Effects::default()
        };
        if chain_fence.is_some() {
            ChainState::push_step(delta, effects, &snapshot);
            return Ok(Some(Txn {
                snapshot,
                value: mutation.value,
                committed: true,
            }));
        }
        let result = self.store.commit_delta(context, delta, effects).await;
        let commit_latency = started.elapsed();
        Metrics::store_commit_observed(
            commit_latency.as_secs_f64(),
            matches!(&result, Err(CoreError::ExecutionConflict)),
        );
        match result {
            Ok(commit) => {
                if commit.view.status.is_terminal()
                    && let Some(flow_control) = self.ports.flow_control.as_deref()
                {
                    let release = ReleaseFlowControl {
                        execution: execution.clone(),
                        transition_id: transition.clone(),
                    };
                    self.apply_flow_control_release(context, flow_control, &release, &commit.view)
                        .await;
                }
                self.promote_artifact_refs(context, execution, &commit.view)
                    .await?;
                Ok(Some(Txn {
                    snapshot: commit.view,
                    value: mutation.value,
                    committed: commit.committed,
                }))
            }
            Err(CoreError::ExecutionConflict) => Ok(None),
            Err(CoreError::InvalidFencing) => {
                Metrics::engine_fencing_rejection("execution");
                Err(CoreError::InvalidFencing)
            }
            Err(err) => Err(err),
        }
    }

    pub(crate) async fn apply_flow_control_release(
        &self,
        context: &NodeContext,
        flow_control: &dyn FlowControlStorePort,
        release: &ReleaseFlowControl,
        view: &ExecutionView,
    ) {
        let release_context = context.with_execution(&release.execution, "", &view.metadata);
        let result = async {
            flow_control
                .release_execution_once(&release_context, release)
                .await?;
            flow_control
                .release_tenant_execution(
                    &release_context,
                    &view.metadata.scope.organization_id,
                    &release.execution,
                    view.status == WorkflowStatus::Succeeded,
                    release_context.authority_now(),
                )
                .await
        }
        .await;
        match result {
            Ok(()) => {
                Metrics::flow_control_release("success");
                if self.store.supports_flow_control_release_recovery()
                    && self
                        .store
                        .ack_flow_control_release(context, release)
                        .await
                        .is_err()
                {
                    Metrics::flow_control_release("error");
                    Metrics::flow_control_release_error();
                }
            }
            Err(error) => {
                Metrics::flow_control_release("error");
                Metrics::flow_control_release_error();
                if self.store.supports_flow_control_release_recovery() {
                    let _ = self
                        .store
                        .fail_flow_control_release(
                            context,
                            release,
                            context.authority_now(),
                            &error.to_string(),
                        )
                        .await;
                }
            }
        }
    }

    pub(crate) async fn drain_flow_control_releases(
        &self,
        context: &NodeContext,
    ) -> Result<usize, CoreError> {
        if !self.store.supports_flow_control_release_recovery() {
            return Ok(0);
        }
        let Some(flow_control) = self.ports.flow_control.as_deref() else {
            return Ok(0);
        };
        let now = context.authority_now();
        let stats = self.store.flow_control_release_stats(context, now).await?;
        Metrics::flow_control_release_pending(stats.pending);
        if let Some(age) = stats.oldest_age {
            let seconds = age.as_secs_f64();
            Metrics::flow_control_release_age(seconds);
            Metrics::flow_control_release_lag(seconds);
        } else {
            Metrics::flow_control_release_age(0.0);
        }
        let releases = self
            .store
            .claim_flow_control_releases(
                context,
                now,
                FLOW_CONTROL_RELEASE_SCAN_LIMIT,
                FLOW_CONTROL_RELEASE_LEASE,
            )
            .await?;
        Metrics::flow_control_release_pending(releases.len());
        let mut succeeded = 0;
        for release in releases {
            let view = self.store.load(context, &release.execution).await?;
            let Some(view) = view else {
                let _ = self
                    .store
                    .fail_flow_control_release(
                        context,
                        &release,
                        context.authority_now(),
                        "execution view is unavailable",
                    )
                    .await;
                Metrics::flow_control_release("error");
                continue;
            };
            let release_context = context.with_execution(&release.execution, "", &view.metadata);
            let release_result = async {
                flow_control
                    .release_execution_once(&release_context, &release)
                    .await?;
                flow_control
                    .release_tenant_execution(
                        &release_context,
                        &view.metadata.scope.organization_id,
                        &release.execution,
                        view.status == WorkflowStatus::Succeeded,
                        release_context.authority_now(),
                    )
                    .await
            }
            .await;
            match release_result {
                Ok(()) => {
                    self.store
                        .ack_flow_control_release(context, &release)
                        .await?;
                    Metrics::flow_control_release("recovered");
                    tracing::info!(
                        event = "flow_control_release_recovered",
                        "flow-control release recovered"
                    );
                    succeeded += 1;
                }
                Err(error) => {
                    Metrics::flow_control_release_error();
                    let _ = self
                        .store
                        .fail_flow_control_release(
                            context,
                            &release,
                            context.authority_now(),
                            &error.to_string(),
                        )
                        .await;
                    Metrics::flow_control_release("error");
                }
            }
        }
        Metrics::flow_control_release_pending(stats.pending.saturating_sub(succeeded));
        Ok(succeeded)
    }

    pub(crate) async fn recover_artifact_promotions(
        &self,
        context: &NodeContext,
    ) -> Result<usize, CoreError> {
        if self.execution_ports()?.artifact_store().is_none() {
            return Ok(0);
        }
        let mut promoted = 0;
        let mut cursor: Option<ExecutionScanCursor> = None;
        loop {
            let page = self
                .store
                .list_execution_scan_page(
                    context,
                    cursor.as_ref(),
                    DEFAULT_EXECUTION_SCAN_PAGE_SIZE,
                )
                .await?;
            for view in page.executions {
                promoted += self
                    .promote_artifact_refs(context, &view.execution, &view)
                    .await?;
            }
            let Some(next_cursor) = page.next_cursor else {
                break;
            };
            if cursor.as_ref() == Some(&next_cursor) {
                return Err(CoreError::Store {
                    reason: "execution recovery scan did not advance its cursor".into(),
                });
            }
            cursor = Some(next_cursor);
        }
        Ok(promoted)
    }

    pub(crate) async fn promote_artifact_refs(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        view: &ExecutionView,
    ) -> Result<usize, CoreError> {
        let artifact_refs = artifact_refs_in_snapshot(view);
        if artifact_refs.is_empty() {
            return Ok(0);
        }
        let store = self.execution_ports()?.artifact_store().ok_or_else(|| {
            CoreError::AdapterNotConfigured {
                adapter: "durable artifact output requires an ArtifactStorePort".into(),
            }
        })?;
        let owner = ArtifactOwner::new("execution", execution.canonical())?;
        let mut promoted = BTreeSet::new();
        for reference in artifact_refs {
            if !promoted.insert(reference.artifact_id.clone()) {
                continue;
            }
            let write_owner = ArtifactOwner::new("artifact_write", reference.artifact_id.clone())?;
            store
                .promote_pin(context, &reference, write_owner, owner.clone())
                .await?;
        }
        Ok(promoted.len())
    }
}

#[cfg(test)]
mod cas_retry_tests {
    use crate::engine::commit::next_cas_delay;
    use rand::{SeedableRng, rngs::StdRng};
    use std::time::Duration;

    #[test]
    fn decorrelated_jitter_is_reproducible_with_injected_rng() {
        let mut first = StdRng::seed_from_u64(7);
        let mut second = StdRng::seed_from_u64(7);
        let mut previous = Duration::from_millis(1);
        for _ in 0..8 {
            let left = next_cas_delay(
                Duration::from_millis(1),
                Duration::from_millis(250),
                previous,
                &mut first,
            );
            let right = next_cas_delay(
                Duration::from_millis(1),
                Duration::from_millis(250),
                previous,
                &mut second,
            );
            assert_eq!(left, right);
            assert!(left <= Duration::from_millis(250));
            previous = left;
        }
    }

    #[test]
    fn decorrelated_jitter_respects_duration_limits() {
        let mut rng = StdRng::seed_from_u64(11);
        let delay = next_cas_delay(Duration::MAX, Duration::MAX, Duration::MAX, &mut rng);
        assert_eq!(delay, Duration::MAX);
    }
}

#[cfg(test)]
mod tests {
    use super::{control_transition_id, validate_control_expected_revision};
    use crate::contracts::ports::ControlReceiptIdentity;
    use crate::domain::context::{ExecutionRef, ProductScope};
    use crate::domain::error::CoreError;
    use crate::engine::lanes::LaneRegistry;
    use tokio::task::yield_now as TaskYieldNow;

    #[test]
    fn control_transition_id_is_stable_and_uses_receipt_identity_and_fingerprint() {
        let identity = ControlReceiptIdentity {
            scope: ProductScope::new("org", "project", "prod").expect("scope"),
            execution: ExecutionRef::new("execution", "run-1").expect("execution"),
            command_id: "command-1".into(),
        };
        let same_identity = identity.clone();
        let other_command = ControlReceiptIdentity {
            command_id: "command-2".into(),
            ..identity.clone()
        };

        let first = control_transition_id(&identity, "sha256:fingerprint-a").expect("id");
        let repeated = control_transition_id(&same_identity, "sha256:fingerprint-a").expect("id");

        assert_eq!(first, repeated);
        assert_ne!(
            first,
            control_transition_id(&other_command, "sha256:fingerprint-a").expect("id")
        );
        assert_ne!(
            first,
            control_transition_id(&identity, "sha256:fingerprint-b").expect("id")
        );
    }

    #[test]
    fn stale_control_receipt_revision_is_a_conflict() {
        assert!(validate_control_expected_revision(7, 7).is_ok());
        assert_eq!(
            validate_control_expected_revision(7, 8),
            Err(CoreError::ExecutionConflict)
        );
    }

    #[test]
    fn productive_commit_keeps_the_typed_delta_boundary() {
        // Arrange
        let source = include_str!("commit.rs");

        // Act
        let production = source
            .split("#[cfg(test)]")
            .next()
            .expect("commit production source");

        // Assert
        assert!(
            production.contains("TransitionDelta::from_transition"),
            "productive commit must construct the typed transition delta"
        );
        assert!(
            production.contains(".commit_delta(context, delta, effects)"),
            "productive commit must cross the typed commit_delta boundary"
        );
        assert!(
            !production.contains(&["Execution", "Delta"].concat()),
            "snapshot JSON deltas must not appear in durable commit production"
        );
    }

    #[tokio::test]
    async fn execution_lanes_serialize_same_execution_and_release_cleanly() {
        let registry = LaneRegistry::new();
        let first = registry.acquire("execution-1").await.expect("first lane");
        let waiting = tokio::spawn({
            let registry = registry.clone();
            async move { registry.acquire("execution-1").await.expect("second lane") }
        });
        TaskYieldNow().await;
        assert!(!waiting.is_finished());
        drop(first);
        let _second = waiting.await.expect("waiting lane task");
    }
}
