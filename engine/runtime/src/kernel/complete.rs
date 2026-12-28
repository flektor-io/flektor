use crate::domain::state::JobKind;

use crate::domain::context::NodeContext;
use crate::domain::state::Job;
use crate::kernel::{Backend, ExecutionResult, KernelError};

pub(crate) async fn handle_complete(
    backend: &Backend,
    ctx: &NodeContext,
    job: Job,
) -> Result<ExecutionResult, KernelError> {
    let Backend::Durable(engine) = backend else {
        return Err(KernelError::UnsupportedSignal(
            "in-process kernel runs nodes inline; there are no jobs to dispatch".into(),
        ));
    };

    let execution = job.execution.clone();
    match job.kind.clone() {
        JobKind::Hook { .. } => {
            Box::pin(engine.handle_hook_run(ctx, job)).await?;
        }
        JobKind::Compensate { .. } | JobKind::Run => Box::pin(engine.handle_run(ctx, job)).await?,
        JobKind::Wake { reason, payload } => {
            Box::pin(engine.handle_wake(ctx, job, reason, payload)).await?;
        }
        JobKind::ExtensionWake { .. } => {
            Box::pin(engine.handle_run(ctx, job)).await?;
        }
        JobKind::CancelOn { payload } => {
            Box::pin(engine.handle_cancel_on(ctx, job, payload)).await?;
        }
        JobKind::ControlStep { .. } => {
            Box::pin(engine.handle_control_step(ctx, job)).await?;
        }
        JobKind::StreamCoordinator { .. } => {
            Box::pin(engine.handle_stream_coordinator(ctx, job)).await?;
        }
        JobKind::StreamWindow { .. } => {
            Box::pin(engine.handle_stream_window(ctx, job)).await?;
        }
        JobKind::WorkflowCallCancellation => {
            engine
                .handle_workflow_call_cancellation_job(ctx, &job)
                .await?;
        }
        JobKind::PublishEvent => Box::pin(engine.handle_publish_event(ctx, job)).await?,
    }

    let snapshot = engine
        .load(ctx, &execution)
        .await?
        .ok_or(KernelError::ExecutionNotFound)?;
    Ok(ExecutionResult::Applied {
        snapshot: Box::new(snapshot),
    })
}
