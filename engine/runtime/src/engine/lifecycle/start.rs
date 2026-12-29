//! Restart planning and the source helpers shared by lifecycle submodules.

use crate::domain::state::{
    STATE_LIFECYCLE_OUTCOME_STATUS, STATE_LIFECYCLE_TERMINAL_ERROR, STATE_LIFECYCLE_TERMINAL_STATUS,
};

use crate::telemetry::Metrics;

use crate::contracts::platform::MonotonicInstant;
use crate::domain::state::HumanTaskReceipt;
use crate::domain::state::NodeProvenance;
use crate::domain::state::{STATE_OUTPUTS, STATE_PROMISES};
use crate::engine::Engine;
use crate::engine::claims::HookJobScope;
use crate::engine::core::{HookMomentExt, RuntimeJobExt};
use crate::engine::{
    BTreeMap, BTreeSet, CoreError, EventKind, ExecutionRef, ExecutionView, HashMap, HookMoment,
    Job, JsonMap, NodeClaimRequest, NodeContext, NodeStatus, STATE_CLAIMS, STATE_SAGA,
    STATE_STATUSES, STATE_SUBSCRIPTIONS, StateMapExt, TimelineEntry, Value, WorkflowDocument,
    WorkflowStatus,
};
use crate::restart::{
    RestartAsNewSeed, RestartAsNewSelector, ReuseDecision, ReusePlan, output_fingerprint,
};

mod control;
mod execution_control;
mod housekeeping;
mod human_task;
mod receipt;
mod rerun;
mod restart;

fn human_task_wake_event(task_id: &str, receipt: &HumanTaskReceipt) -> JsonMap {
    JsonMap::from_iter([
        ("taskId".into(), Value::String(task_id.to_owned())),
        ("state".into(), Value::String(receipt.state.clone())),
        (
            "completionDigest".into(),
            Value::String(receipt.digest.clone()),
        ),
    ])
}

fn apply_reuse_plan(state: &mut ExecutionView, plan: &ReusePlan, source: &ExecutionRef) {
    let reused = plan
        .reused()
        .map(|entry| (entry.node_id.as_str(), entry))
        .collect::<BTreeMap<_, _>>();

    state.nodes_mut().retain(|name, _| {
        reused.contains_key(name.as_str())
            || plan
                .entries
                .iter()
                .any(|entry| entry.node_id == *name && entry.decision != ReuseDecision::Reuse)
    });

    for (name, node) in state.nodes_mut().iter_mut() {
        if let Some(entry) = reused.get(name.as_str()) {
            node.provenance = Some(NodeProvenance::Reused {
                source: source.clone(),
                source_sequence: entry.source_range.last_sequence.into(),
                output_fingerprint: entry
                    .output_fingerprint
                    .clone()
                    .unwrap_or_else(|| output_fingerprint(&node.output)),
            });
        } else {
            node.status = NodeStatus::Pending;
            node.output = JsonMap::new().into();
            node.error.clear();
            node.attempts = 0;
            node.attempt_history.clear();
            node.skip_reason = None;
            node.repeat_state = None;
            node.provenance = None;
        }
    }
}

fn planner_seed(state: &ExecutionView) -> (HashMap<String, NodeStatus>, HashMap<String, JsonMap>) {
    let statuses = state
        .nodes
        .iter()
        .map(|(name, node)| (name.clone(), node.status))
        .collect();
    let outputs = state
        .nodes
        .iter()
        .filter(|(_, node)| node.status == NodeStatus::Succeeded)
        .map(|(name, node)| (name.clone(), node.output.as_ref().clone()))
        .collect();
    (statuses, outputs)
}

fn has_unconfirmed_effects(view: &ExecutionView) -> bool {
    view.state
        .get("pending_outbox")
        .and_then(Value::as_bool)
        .unwrap_or(false)
}

fn derive_restart_as_new_seed(
    source: &ExecutionView,
    target: &WorkflowDocument,
    new_execution: &ExecutionRef,
    selector: &RestartAsNewSelector,
) -> Result<RestartAsNewSeed, CoreError> {
    selector.validate()?;
    const RESERVED_STATE_KEYS: [&str; 8] = [
        STATE_CLAIMS,
        STATE_OUTPUTS,
        STATE_PROMISES,
        STATE_SAGA,
        STATE_STATUSES,
        STATE_SUBSCRIPTIONS,
        STATE_LIFECYCLE_OUTCOME_STATUS,
        STATE_LIFECYCLE_TERMINAL_STATUS,
    ];
    if let Some(_key) = selector
        .state_keys
        .iter()
        .find(|key| RESERVED_STATE_KEYS.contains(&key.as_str()))
    {
        return Err(CoreError::InvalidCommand {
            reason: format!(
                "restartAsNew cannot derive reserved state key {key}",
                key = "<redacted>"
            ),
        });
    }

    let state = selector
        .state_keys
        .iter()
        .filter_map(|key| {
            source
                .state
                .get(key)
                .cloned()
                .map(|value| (key.clone(), value))
        })
        .collect();
    let kv_state = source
        .kv_state
        .iter()
        .filter(|(key, _)| {
            selector
                .state_keys
                .iter()
                .any(|selected| selected == &key.to_string())
        })
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    let target_nodes = target
        .nodes
        .iter()
        .map(|node| node.id.as_str())
        .collect::<BTreeSet<_>>();
    let outputs = selector
        .invocation_outputs
        .iter()
        .filter(|node| target_nodes.contains(node.as_str()))
        .filter_map(|node| {
            source
                .nodes
                .get(node)
                .map(|state| (node.clone(), state.output.as_ref().clone()))
        })
        .collect();

    let promises = if selector.promise_views.is_empty() {
        None
    } else {
        let mut selected = source.state.promises();
        selected.retain(|promise| {
            selector
                .promise_views
                .iter()
                .any(|name| name == &promise.promise.name)
        });
        for promise in selected.entries_mut() {
            promise.rebind_execution(new_execution.clone())?;
        }
        Some(
            serde_json::to_value(selected).map_err(|_error| CoreError::Message {
                message: format!("promise derivation failed: {error}", error = "<redacted>"),
            })?,
        )
    };

    Ok(RestartAsNewSeed {
        state,
        outputs,
        kv_state,
        promises,
    })
}

struct ClaimStage(MonotonicInstant);

impl Drop for ClaimStage {
    fn drop(&mut self) {
        Metrics::claim_stage_observed(self.0.elapsed());
    }
}

fn scopeguard_claim(started: MonotonicInstant) -> ClaimStage {
    ClaimStage(started)
}

fn put_control_lifecycle_keys(state: &mut JsonMap, status: WorkflowStatus, reason: &str) {
    state.insert(
        STATE_LIFECYCLE_TERMINAL_STATUS.into(),
        Value::String(status.to_string()),
    );
    state.insert(
        STATE_LIFECYCLE_OUTCOME_STATUS.into(),
        Value::String(status.as_str().into()),
    );
    if reason.is_empty() {
        state.remove(STATE_LIFECYCLE_TERMINAL_ERROR);
    } else {
        state.insert(
            STATE_LIFECYCLE_TERMINAL_ERROR.into(),
            Value::String(reason.to_string()),
        );
    }
}

fn push_control_terminal(
    snapshot: &mut ExecutionView,
    status: WorkflowStatus,
    reason: &str,
    now: chrono::DateTime<chrono::Utc>,
    allow_paused: bool,
) {
    snapshot.finished_at = Some(now);
    snapshot.termination_error = (!reason.is_empty()).then_some(reason.to_string());
    snapshot.timeline_mut().push(TimelineEntry {
        kind: match status {
            WorkflowStatus::Cancelled => EventKind::ExecutionCancelled,
            WorkflowStatus::Failed => EventKind::ExecutionTerminated,
            WorkflowStatus::Paused if allow_paused => EventKind::ExecutionPaused,
            _ => EventKind::WorkflowFinished,
        },
        at: now,
        terminal_status: status.to_string(),
        error_message: reason.to_string(),
        ..TimelineEntry::default()
    });
}

impl Engine {
    pub(crate) async fn claim(
        &self,
        context: &NodeContext,
        job: &Job,
    ) -> Result<Option<ExecutionView>, CoreError> {
        self.claim_from(context, job, None).await
    }

    /// Claims `job`, starting from `preloaded` when the caller has just loaded the view and
    /// committed nothing since. The revision check after the claim reloads a view that changed.
    pub(crate) async fn claim_from(
        &self,
        context: &NodeContext,
        job: &Job,
        preloaded: Option<ExecutionView>,
    ) -> Result<Option<ExecutionView>, CoreError> {
        self.ensure_membership(context).await?;
        let claim_started = self.execution_platform.monotonic_now();
        let _claim_stage = scopeguard_claim(claim_started);
        let initial = match preloaded {
            Some(view) => view,
            None => {
                let load_started = self.execution_platform.monotonic_now();
                let view = self
                    .store
                    .load(context, &job.execution)
                    .await?
                    .ok_or(CoreError::ExecutionNotFound)?;
                Metrics::store_load_observed(
                    load_started.elapsed(),
                    view.timeline.len(),
                    view.nodes.len(),
                );
                view
            }
        };
        if !job.is_current_in(&initial) {
            if job.precedes_suspension(&initial) {
                return Err(CoreError::ExecutionConflict);
            }
            return Ok(None);
        }
        let claim_context =
            context.with_execution(&job.execution, &job.invocation_id, &initial.metadata);
        let Some(claim) = self
            .store
            .claim(
                &claim_context,
                NodeClaimRequest {
                    execution: job.execution.clone(),
                    node: job.node.id.to_string(),
                    invocation_id: job.invocation_id.to_string(),
                    generation: job.generation,
                    owner_id: self.owner_id.clone(),
                    engine_instance_id: self.membership.instance_id.clone(),
                    engine_epoch: self.engine_epoch(),
                    fencing_token: None,
                    now: self.clock.now(),
                    lease_duration: self.claim_lease,
                },
            )
            .await?
        else {
            // Storage represents both an ineligible invocation and an existing live claim as
            // `None`. Recheck currentness so a redelivery that lost the claim race stays queued.
            let current = self.store.load(context, &job.execution).await?;
            if current
                .as_ref()
                .is_some_and(|snapshot| job.is_current_in(snapshot))
            {
                return Err(CoreError::ExecutionConflict);
            }
            return Ok(None);
        };
        Metrics::claim_observed(false);
        Metrics::engine_claim("claimed");
        let claim_key = (
            job.execution.execution_id.to_string(),
            job.invocation_id.to_string(),
        );
        if self
            .active_claims
            .with(&claim_key, |claims| {
                claims.insert(claim_key.clone(), claim);
            })
            .is_err()
        {
            return Err(CoreError::Store {
                reason: "active claims lock poisoned".into(),
            });
        }

        if self
            .store
            .view_revision_matches(context, &job.execution, initial.revision)
            .await?
        {
            return Ok(Some(initial));
        }

        let load_started = self.execution_platform.monotonic_now();
        let reloaded = self.store.load(&claim_context, &job.execution).await?;
        if let Some(view) = &reloaded {
            Metrics::store_load_observed(
                load_started.elapsed(),
                view.timeline.len(),
                view.nodes.len(),
            );
            Metrics::claim_reload_observed(load_started.elapsed());
        }
        Ok(reloaded)
    }

    pub(crate) fn apply_control_terminal(
        &self,
        current: &ExecutionView,
        next: &mut ExecutionView,
        status: WorkflowStatus,
        reason: &str,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Vec<Job>, CoreError> {
        let mut jobs = Vec::new();
        let mut lifecycle_status = status;
        if !current.definition.hooks.is_empty()
            && matches!(status, WorkflowStatus::Cancelled | WorkflowStatus::Failed)
        {
            put_control_lifecycle_keys(&mut next.state, status, reason);
            let outcome_moment = if status == WorkflowStatus::Cancelled {
                HookMoment::Cancelled
            } else {
                HookMoment::Failure
            };
            let moment = if current.definition.hooks.get(outcome_moment).is_some() {
                outcome_moment
            } else {
                HookMoment::Exit
            };
            let hook = current
                .definition
                .hooks
                .get(outcome_moment)
                .or_else(|| current.definition.hooks.get(HookMoment::Exit));
            if let Some(hook) = hook {
                let (job, invocation_id) = self.hook_job_for(
                    &HookJobScope {
                        execution: &current.execution,
                        generation: current.generation,
                        definition_hash: &current.definition_hash,
                        namespace: &current.metadata.namespace,
                        environment: &current.metadata.environment,
                    },
                    moment,
                    hook,
                )?;
                next.pending_invocations
                    .insert(moment.pending_key(), invocation_id);
                jobs.push(job);
                lifecycle_status = WorkflowStatus::Running;
                next.finished_at = None;
                next.termination_error = None;
            } else {
                push_control_terminal(next, status, reason, now, false);
            }
        } else {
            next.status = status;
            push_control_terminal(next, status, reason, now, true);
        }
        next.status = lifecycle_status;
        Ok(jobs)
    }
}

#[cfg(test)]
mod tests;
