//! Collects the transitions of an inlined chain before one atomic commit.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::Future;
use std::mem::take;

use crate::contracts::ports::{ChainedTransition, Effects, NodeClaim, TransitionDelta};
use crate::domain::context::{InvocationId, NodeContext};
use crate::domain::error::CoreError;
use crate::domain::state::{AttemptRecord, ExecutionView, Job};
use crate::domain::workflow::{NodeStatus, WorkflowStatus};

tokio::task_local! {
    static CHAIN: RefCell<ChainState>;
}

/// Work a completion does after its commit, kept until the chain is durable.
pub(crate) struct DeferredCompletion {
    pub(crate) context: NodeContext,
    pub(crate) job: Job,
    pub(crate) attempt_history: Vec<AttemptRecord>,
    pub(crate) snapshot: ExecutionView,
    pub(crate) ready_pending: Vec<(String, String)>,
    pub(crate) node_status: NodeStatus,
    pub(crate) status: WorkflowStatus,
    pub(crate) history_warning: bool,
    pub(crate) skipped: Vec<String>,
}

/// Transitions collected for one chain, in commit order.
pub(crate) struct ChainState {
    pub(crate) head_invocation: String,
    pub(crate) claim: NodeClaim,
    pub(crate) current: Option<ExecutionView>,
    pub(crate) steps: Vec<ChainedTransition>,
    pub(crate) deferred: Vec<DeferredCompletion>,
    /// Jobs of `steps` that the chain has not considered yet, as a step and an invocation.
    frontier: VecDeque<(usize, InvocationId)>,
}

impl ChainState {
    pub(crate) fn new(head_invocation: String, claim: NodeClaim) -> Self {
        Self {
            head_invocation,
            claim,
            current: None,
            steps: Vec::new(),
            deferred: Vec::new(),
            frontier: VecDeque::new(),
        }
    }

    pub(crate) async fn scope<F: Future>(self, future: F) -> F::Output {
        CHAIN.scope(RefCell::new(self), future).await
    }

    pub(crate) fn collecting() -> bool {
        CHAIN.try_with(|_| ()).is_ok()
    }

    pub(crate) fn with<R>(action: impl FnOnce(&mut ChainState) -> R) -> Option<R> {
        CHAIN.try_with(|state| action(&mut state.borrow_mut())).ok()
    }

    pub(crate) fn take_current() -> Option<ExecutionView> {
        Self::with(|state| state.current.take()).flatten()
    }

    pub(crate) fn push_step(delta: TransitionDelta, effects: Effects, snapshot: &ExecutionView) {
        Self::with(|state| {
            state.current = Some(snapshot.clone());
            state.steps.push(ChainedTransition { delta, effects });
        });
    }

    /// Adds the jobs of the last step to the end of the frontier.
    pub(crate) fn extend_frontier() {
        Self::with(|state| {
            if let Some(index) = state.steps.len().checked_sub(1) {
                state.frontier.extend(
                    state.steps[index]
                        .effects
                        .jobs
                        .iter()
                        .map(|job| (index, job.invocation_id.clone())),
                );
            }
        });
    }

    /// Moves the next job out of the step that made it ready, with the view it runs on. A job that
    /// `admits` rejects stays in its step and is published with it.
    pub(crate) fn take_next(
        admits: impl FnOnce(&Job, &ExecutionView) -> bool,
    ) -> Result<Option<(Job, ExecutionView)>, CoreError> {
        Self::with(|state| {
            let (Some((index, invocation)), Some(view)) =
                (state.frontier.front(), state.current.as_ref())
            else {
                return Ok(None);
            };
            let jobs = &mut state.steps[*index].effects.jobs;
            // A second entry of one invocation has no job left and must not run again.
            let position = jobs
                .iter()
                .position(|job| job.invocation_id == *invocation)
                .ok_or(CoreError::ExecutionConflict)?;
            if !admits(&jobs[position], view) {
                return Ok(None);
            }
            let job = jobs.remove(position);
            jobs.retain(|queued| queued.invocation_id != job.invocation_id);
            let view = view.clone();
            state.frontier.pop_front();
            Ok(Some((job, view)))
        })
        .unwrap_or(Ok(None))
    }

    pub(crate) fn push_deferred(deferred: DeferredCompletion) {
        Self::with(|state| state.deferred.push(deferred));
    }

    pub(crate) fn take_all() -> Option<ChainState> {
        CHAIN
            .try_with(|state| {
                let mut state = state.borrow_mut();
                ChainState {
                    head_invocation: take(&mut state.head_invocation),
                    claim: state.claim.clone(),
                    current: state.current.take(),
                    steps: take(&mut state.steps),
                    deferred: take(&mut state.deferred),
                    frontier: take(&mut state.frontier),
                }
            })
            .ok()
    }
}

#[cfg(test)]
mod tests {
    use chrono::Utc;
    use serde_json::{from_value, json, to_value};

    use super::ChainState;
    use crate::contracts::ports::{Effects, NodeClaim, TransitionDelta};
    use crate::domain::context::{ExecutionContext, ExecutionRef, InvocationId};
    use crate::domain::error::CoreError;
    use crate::domain::state::{
        ExecutionView, FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot, FencingToken, Job,
    };

    fn claim() -> NodeClaim {
        NodeClaim {
            execution: ExecutionRef::new("execution", "run").expect("execution"),
            node: "node".into(),
            invocation_id: "invocation".into(),
            generation: 1,
            owner_id: "owner".into(),
            engine_instance_id: None,
            engine_epoch: None,
            fencing_token: FencingToken(1),
            expires_at: Utc::now(),
        }
    }

    #[tokio::test]
    async fn collecting_is_true_only_inside_a_chain_scope() {
        // Arrange
        let outside = ChainState::collecting();
        let state = ChainState::new("invocation".into(), claim());

        // Act
        let inside = state.scope(async { ChainState::collecting() }).await;

        // Assert
        assert!(!outside);
        assert!(inside);
        assert!(!ChainState::collecting());
    }

    #[tokio::test]
    async fn a_scope_starts_without_steps_or_a_current_view() {
        // Arrange
        let state = ChainState::new("invocation".into(), claim());

        // Act
        let (current, taken) = state
            .scope(async {
                let current = ChainState::take_current();
                (current.is_none(), ChainState::take_all())
            })
            .await;

        // Assert
        assert!(current);
        let taken = taken.expect("state inside the scope");
        assert!(taken.steps.is_empty());
        assert!(taken.deferred.is_empty());
        assert_eq!(taken.head_invocation, "invocation");
    }

    fn view() -> ExecutionView {
        from_value(json!({
            "schema_version": 1,
            "execution": {"executionId": "execution", "runId": "run-0"},
            "event": {}, "context": {},
            "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
            "feature_decision_snapshot": to_value(FeatureDecisionSnapshot::empty()).expect("snapshot"),
            "metadata": to_value(ExecutionContext::default()).expect("metadata"),
            "state": {}, "status": "running",
            "revision": 0, "pending_invocations": {}, "timeline": [], "nodes": {}
        }))
        .expect("view")
    }

    fn job(invocation: &str) -> Job {
        from_value(json!({
            "schema_version": 1,
            "execution": {"executionId": "execution", "runId": "run-0"},
            "invocation_id": invocation,
            "generation": 0,
            "transition_id": "transition",
            "node": {"id": invocation}
        }))
        .expect("job")
    }

    /// Collects a step that made `invocations` ready.
    fn push_step(invocations: &[&str]) {
        let before = view();
        let mut after = before.clone();
        after.revision += 1;
        after.metadata.now = Some(Utc::now());
        let delta = TransitionDelta::from_transition(
            &before,
            &after,
            "transition",
            before.execution.clone(),
            None,
            None,
            None,
        )
        .expect("delta");
        let effects = Effects {
            jobs: invocations
                .iter()
                .map(|invocation| job(invocation))
                .collect(),
            ..Effects::default()
        };
        ChainState::push_step(delta, effects, &after);
        ChainState::extend_frontier();
    }

    fn next(admits: bool) -> Result<Option<InvocationId>, CoreError> {
        ChainState::take_next(|_, _| admits).map(|taken| taken.map(|(job, _)| job.invocation_id))
    }

    fn published() -> Vec<Vec<String>> {
        ChainState::take_all()
            .expect("state inside the scope")
            .steps
            .iter()
            .map(|step| {
                step.effects
                    .jobs
                    .iter()
                    .map(|job| job.invocation_id.to_string())
                    .collect()
            })
            .collect()
    }

    #[tokio::test]
    async fn accepted_jobs_leave_their_step_in_the_order_they_became_ready() {
        // Arrange
        let state = ChainState::new("invocation".into(), claim());

        // Act
        let (taken, rejected, published) = state
            .scope(async {
                push_step(&["a", "b", "c"]);
                let mut taken = vec![next(true).expect("a").expect("a")];
                push_step(&["d", "e"]);
                for _ in 0..3 {
                    taken.push(next(true).expect("next").expect("next"));
                }
                (taken, next(false).expect("rejected"), published())
            })
            .await;

        // Assert
        let taken = taken.iter().map(ToString::to_string).collect::<Vec<_>>();
        assert_eq!(taken, ["a", "b", "c", "d"]);
        assert!(rejected.is_none());
        assert_eq!(published, [vec![], vec!["e".to_owned()]]);
    }

    #[tokio::test]
    async fn a_rejected_job_keeps_its_place_and_stops_later_siblings() {
        // Arrange
        let state = ChainState::new("invocation".into(), claim());

        // Act
        let (first, published) = state
            .scope(async {
                push_step(&["a", "b"]);
                (next(false).expect("rejected"), published())
            })
            .await;

        // Assert
        assert!(first.is_none());
        assert_eq!(published, [["a".to_owned(), "b".to_owned()]]);
    }

    #[tokio::test]
    async fn a_repeated_invocation_never_runs_twice() {
        // Arrange
        let state = ChainState::new("invocation".into(), claim());

        // Act
        let (first, second, published) = state
            .scope(async {
                push_step(&["a", "a"]);
                (next(true), next(true), published())
            })
            .await;

        // Assert
        assert!(first.expect("first").is_some());
        assert!(matches!(second, Err(CoreError::ExecutionConflict)));
        assert_eq!(published, [Vec::<String>::new()]);
    }
}
