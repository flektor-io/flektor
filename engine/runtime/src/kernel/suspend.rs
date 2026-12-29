use crate::domain::context::NodeContext;
use crate::domain::state::{Job, JobKind, WakePayload};
use crate::kernel::{Backend, ExecutionResult, KernelError, WakeReason};

pub(crate) async fn handle_wake(
    backend: &Backend,
    ctx: &NodeContext,
    job: Job,
    reason: WakeReason,
    payload: WakePayload,
) -> Result<ExecutionResult, KernelError> {
    dispatch(
        backend,
        ctx,
        Job {
            kind: JobKind::Wake {
                reason: reason.into(),
                payload,
            },
            ..job
        },
        "in-process kernel resolves suspensions inline; there is nothing to wake",
    )
    .await
}

pub(crate) async fn handle_compensate(
    backend: &Backend,
    ctx: &NodeContext,
    job: Job,
) -> Result<ExecutionResult, KernelError> {
    dispatch(
        backend,
        ctx,
        job,
        "in-process kernel compensates inline; there is nothing to dispatch",
    )
    .await
}

async fn dispatch(
    backend: &Backend,
    ctx: &NodeContext,
    job: Job,
    in_process_message: &str,
) -> Result<ExecutionResult, KernelError> {
    let Backend::Durable(engine) = backend else {
        return Err(KernelError::UnsupportedSignal(in_process_message.into()));
    };

    let execution = job.execution.clone();
    engine.handle_job(ctx, job).await?;

    let snapshot = engine
        .load(ctx, &execution)
        .await?
        .ok_or(KernelError::ExecutionNotFound)?;
    Ok(ExecutionResult::Applied {
        snapshot: Box::new(snapshot),
    })
}
