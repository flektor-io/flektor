use crate::contracts::ports::{QueueControlAction, QueueControlRequest};
use crate::domain::context::ExecutionRef;

use crate::domain::context::NodeContext;
use crate::domain::node::WakeReason;
use crate::domain::state::ExecutionView;
use crate::kernel::{Backend, ControlCommand, ExecutionResult, KernelError};
use crate::restart::RestartRequest;

pub(crate) async fn handle_control(
    backend: &Backend,
    ctx: &NodeContext,
    execution: &ExecutionRef,
    command: ControlCommand,
) -> Result<ExecutionResult, KernelError> {
    let Backend::Durable(engine) = backend else {
        return Err(KernelError::UnsupportedSignal(
            "in-process kernel has no in-flight execution to control".into(),
        ));
    };

    if let ControlCommand::PreviewRestart {
        up_to_sequence,
        target_definition,
        target_version,
        profile_override,
    } = command
    {
        let preview = engine
            .preview_restart(
                ctx,
                execution,
                up_to_sequence,
                target_definition,
                target_version,
                profile_override,
            )
            .await?;
        return Ok(ExecutionResult::Previewed {
            execution: execution.clone(),
            preview: Box::new(preview),
        });
    }

    let snapshot: ExecutionView = match command {
        ControlCommand::Pause { reason } => engine.pause(ctx, execution, reason).await?,
        ControlCommand::Resume => engine.resume(ctx, execution).await?,
        ControlCommand::Cancel { reason } => engine.cancel(ctx, execution, reason).await?,
        ControlCommand::Terminate { reason } => engine.terminate(ctx, execution, reason).await?,
        ControlCommand::ResolveIncident {
            incident_id,
            expected_revision,
        } => {
            engine
                .resolve_incident(ctx, execution, incident_id, expected_revision)
                .await?
        }
        ControlCommand::Rerun { from_node } => {
            let from = from_node.ok_or_else(|| {
                KernelError::Other("rerun requires the node to restart from".into())
            })?;
            engine.rerun(ctx, execution, &from).await?
        }
        ControlCommand::ResumeFromBreakpoint { node, mode, reason } => {
            engine
                .resume_from_breakpoint(ctx, execution, &node, mode, reason)
                .await?
        }
        ControlCommand::RestartFromPrefix {
            up_to_sequence,
            target_definition,
            target_version,
            preview_token,
            profile_override,
            reason,
        } => {
            engine
                .restart_from_prefix(
                    ctx,
                    execution,
                    RestartRequest {
                        up_to_sequence: up_to_sequence.into(),
                        target_definition,
                        target_version,
                        preview_token,
                        profile_override,
                        reason,
                    },
                )
                .await?
        }
        ControlCommand::RestartAsNew {
            derive,
            target_definition,
            target_version,
            reason,
        } => {
            let receipt = engine
                .restart_as_new(
                    ctx,
                    execution,
                    derive,
                    target_definition,
                    target_version,
                    reason,
                )
                .await?;
            engine
                .load(ctx, &receipt.new_execution)
                .await?
                .ok_or(KernelError::ExecutionNotFound)?
        }
        ControlCommand::ResetToPoint {
            up_to_sequence,
            preview_token,
            reason,
        } => {
            engine
                .reset_to_point(ctx, execution, up_to_sequence, preview_token, reason)
                .await?
        }
        ControlCommand::ResumeSaga => engine.resume_saga(ctx, execution).await?,
        ControlCommand::RepinExecution { expected_revision } => {
            engine
                .repin_execution(ctx, execution, expected_revision)
                .await?
        }
        ControlCommand::WakeWait { node, payload } => {
            engine
                .wake_wait(ctx, execution, &node, WakeReason::Event, payload)
                .await?
        }
        ControlCommand::CompleteHumanTask {
            task_id,
            completion,
        } => {
            engine
                .complete_human_task(ctx, execution, &task_id, completion)
                .await?
                .1
        }
        ControlCommand::RejectHumanTask {
            task_id,
            completion,
        } => {
            engine
                .reject_human_task(ctx, execution, &task_id, completion)
                .await?
                .1
        }
        ControlCommand::CancelHumanTask { task_id, reason } => {
            engine
                .cancel_human_task(ctx, execution, &task_id, &reason)
                .await?
                .1
        }
        ControlCommand::Reschedule {
            item_id,
            expected_revision,
            run_at,
            reason,
            actor,
            idempotency_key,
        } => {
            engine
                .control_queue_item(
                    ctx,
                    QueueControlRequest {
                        item_id,
                        expected_revision,
                        reason,
                        actor,
                        idempotency_key,
                        action: QueueControlAction::Reschedule { run_at },
                    },
                )
                .await?;
            engine
                .load(ctx, execution)
                .await?
                .ok_or(KernelError::ExecutionNotFound)?
        }
        ControlCommand::Dequeue {
            item_id,
            expected_revision,
            reason,
            actor,
            idempotency_key,
        } => {
            engine
                .control_queue_item(
                    ctx,
                    QueueControlRequest {
                        item_id,
                        expected_revision,
                        reason,
                        actor,
                        idempotency_key,
                        action: QueueControlAction::Dequeue,
                    },
                )
                .await?;
            engine
                .load(ctx, execution)
                .await?
                .ok_or(KernelError::ExecutionNotFound)?
        }
        ControlCommand::PreviewRestart { .. } => {
            unreachable!("the preview exits before reaching this point")
        }
    };

    Ok(ExecutionResult::Applied {
        snapshot: Box::new(snapshot),
    })
}
