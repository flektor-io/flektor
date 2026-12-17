//! Commits completed wake transitions and requeues lock waits.

use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use crate::domain::state::Job;
use crate::domain::utils::JsonMap;
use crate::domain::workflow::EventKind;
use crate::engine::Engine;
use crate::engine::execution::node::WakeCommitValue;
use crate::kernel::Txn;

impl Engine {
    pub(super) async fn finish_wake(
        &self,
        wake_context: &NodeContext,
        job: &Job,
        result: Txn<WakeCommitValue>,
    ) -> Result<(), CoreError> {
        if !result.committed {
            self.release_job_claim(wake_context, job).await?;
            return Ok(());
        }
        let (registration, ready_pending, timed_out) = result.value;
        if let Some(registration) = registration {
            self.cancel_suspend(wake_context, &registration).await?;
        }
        for (node_id, invocation_id) in ready_pending {
            let node_context = wake_context.with_execution(
                &job.execution,
                &invocation_id,
                &result.snapshot.metadata,
            );
            self.emit_event_for_view(
                &node_context,
                &result.snapshot,
                Some(&node_id),
                EventKind::NodeStarted,
                JsonMap::new(),
            )
            .await;
        }
        if timed_out {
            self.emit_event_for_view(
                wake_context,
                &result.snapshot,
                Some(&job.node.id),
                EventKind::WaitTimedOut,
                JsonMap::new(),
            )
            .await;
        }
        self.emit_event_for_view(
            wake_context,
            &result.snapshot,
            Some(&job.node.id),
            EventKind::WaitWoken,
            JsonMap::new(),
        )
        .await;
        self.release_job_claim(wake_context, job).await
    }
}
