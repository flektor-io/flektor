//! Collects the transitions of an inlined chain before one atomic commit (RFC PERF-24 WP3).

use std::cell::RefCell;
use std::future::Future;
use std::mem::take;

use crate::contracts::ports::{ChainedTransition, Effects, NodeClaim, TransitionDelta};
use crate::domain::context::NodeContext;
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
}

impl ChainState {
    pub(crate) fn new(head_invocation: String, claim: NodeClaim) -> Self {
        Self {
            head_invocation,
            claim,
            current: None,
            steps: Vec::new(),
            deferred: Vec::new(),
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
                }
            })
            .ok()
    }
}

#[cfg(test)]
mod tests {
    use chrono::Utc;

    use super::ChainState;
    use crate::contracts::ports::NodeClaim;
    use crate::domain::context::ExecutionRef;
    use crate::domain::state::FencingToken;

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
}
