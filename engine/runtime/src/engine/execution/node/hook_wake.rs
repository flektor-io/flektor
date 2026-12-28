//! Handles wake events for workflow hooks.

use crate::domain::context::{ExecutionContext, NodeContext};
use crate::domain::error::CoreError;
use crate::domain::node::{HookMoment, WakeReason};
use crate::domain::state::{Job, JobKind, WakePayload};
use crate::domain::utils::JsonMap;
use crate::domain::workflow::WorkflowStatus;
use crate::engine::Engine;
use crate::engine::completion::HookCompletionInput;
use serde_json::Value;

impl Engine {
    pub(crate) async fn handle_hook_wake(
        &self,
        context: &NodeContext,
        job: Job,
        moment: HookMoment,
        reason: WakeReason,
        payload: WakePayload,
    ) -> Result<(), CoreError> {
        let mut hook_job = job;
        hook_job.kind = JobKind::Hook { moment };
        let claim_metadata = ExecutionContext {
            execution: hook_job.execution.clone(),
            invocation_id: hook_job.invocation_id.to_string(),
            namespace: hook_job.namespace.clone(),
            environment: hook_job.environment.clone(),
            ..Default::default()
        };
        let claim_context = context.with_execution(
            &hook_job.execution,
            &hook_job.invocation_id,
            &claim_metadata,
        );
        let Some(claimed) = self.claim(&claim_context, &hook_job).await? else {
            return Ok(());
        };
        if claimed.control.pause_requested
            || matches!(
                claimed.status,
                WorkflowStatus::Paused | WorkflowStatus::Pausing
            )
        {
            self.release_claim(context, &claimed, &hook_job.invocation_id)
                .await?;
            self.wake_wait(
                context,
                &hook_job.execution,
                &hook_job.node.id,
                reason,
                payload.event,
            )
            .await?;
            return Ok(());
        }

        if reason == WakeReason::Repeat {
            self.release_claim(context, &claimed, &hook_job.invocation_id)
                .await?;
            self.queue.enqueue(context, hook_job).await?;
            return Ok(());
        }

        let mut output = JsonMap::new();
        let run_err = match reason {
            WakeReason::Timer => {
                output.insert("woken".into(), Value::Bool(true));
                output.insert("reason".into(), Value::String("timer".into()));
                None
            }
            WakeReason::Event => {
                output.insert("matched".into(), Value::Bool(true));
                output.insert("reason".into(), Value::String("event".into()));
                output.insert("event".into(), Value::Object(payload.event));
                if let Some(name) = payload.event_name {
                    output.insert("eventName".into(), Value::String(name));
                }
                if let Some(digest) = payload.correlation_digest {
                    output.insert("correlationDigest".into(), Value::String(digest));
                }
                None
            }
            WakeReason::Promise => {
                output.insert("matched".into(), Value::Bool(true));
                output.insert("reason".into(), Value::String("promise".into()));
                if let Some(value) = payload.promise_value {
                    output.insert("value".into(), value);
                }
                payload
                    .promise_error
                    .as_ref()
                    .and_then(Value::as_object)
                    .and_then(|error| error.get("message"))
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            }
            WakeReason::Timeout => Some("wait timed out".to_string()),
            WakeReason::Repeat => unreachable!("repeat wakes are requeued above"),
            WakeReason::Lock => None,
            WakeReason::HumanTask => {
                output.insert("reason".into(), Value::String("human_task".into()));
                for (key, value) in payload.event {
                    output.insert(key, value);
                }
                None
            }
        };
        let mut wake_metadata = claimed.metadata.clone();
        wake_metadata.now = Some(self.clock.now());
        let context =
            context.with_execution(&hook_job.execution, &hook_job.invocation_id, &wake_metadata);
        self.persist_hook_complete(HookCompletionInput {
            context: &context,
            job: &hook_job,
            moment,
            output,
            variables: Default::default(),
            extension_state: Default::default(),
            run_err: run_err.as_deref(),
            attempts: 1,
            max_attempts: 1,
            attempt_history: &[],
        })
        .await
    }
}
