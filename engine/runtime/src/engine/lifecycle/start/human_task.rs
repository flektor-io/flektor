//! Human-task completion, cancellation, listing, and waiter notification.

use crate::contracts::ports::HumanTaskPort;
use crate::domain::node::{Operation, SubscriptionKind};
use crate::domain::state::{HumanTaskCompletion, HumanTaskReceipt, HumanTaskView};
use crate::engine::lifecycle::start::human_task_wake_event;
use crate::engine::{
    Arc, CompiledRedaction, CoreError, Engine, ExecutionRef, ExecutionView, JsonMap, NodeContext,
    NodeStatus, StateMapExt, Value, WakeReason,
};

impl Engine {
    pub async fn complete_human_task(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
        completion: HumanTaskCompletion,
    ) -> Result<(HumanTaskReceipt, ExecutionView), CoreError> {
        let port = self.human_task_port()?;
        let input = completion.input.clone();
        let receipt = port
            .complete_task(context, execution, task_id, completion)
            .await?;
        let mut event = human_task_wake_event(task_id, &receipt);
        if receipt.state == "succeeded" {
            event.insert("input".into(), input);
        }
        self.wake_human_task_waiters(context, execution, &receipt, event)
            .await?;
        Ok((receipt, self.require_view(context, execution).await?))
    }

    pub async fn reject_human_task(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
        completion: HumanTaskCompletion,
    ) -> Result<(HumanTaskReceipt, ExecutionView), CoreError> {
        let port = self.human_task_port()?;
        let reason = completion.reason.clone();
        let receipt = port
            .reject_task(context, execution, task_id, completion)
            .await?;
        let mut event = human_task_wake_event(task_id, &receipt);
        if let Some(reason) = reason {
            event.insert("reason".into(), Value::String(reason));
        }
        self.wake_human_task_waiters(context, execution, &receipt, event)
            .await?;
        Ok((receipt, self.require_view(context, execution).await?))
    }

    pub async fn cancel_human_task(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
        reason: &str,
    ) -> Result<(HumanTaskReceipt, ExecutionView), CoreError> {
        let port = self.human_task_port()?;
        let pending_post_approval =
            if let Some(task) = port.peek_task(context, execution, task_id).await? {
                if task.state != "awaiting" {
                    false
                } else {
                    let current = self.require_view(context, execution).await?;
                    current.definition.nodes.iter().any(|node| {
                        node.id == task.node_id
                            && node.operation == Operation::HumanTask
                            && node.input.get("mode").and_then(Value::as_str) == Some("post")
                            && node
                                .input
                                .get("onCancel")
                                .and_then(Value::as_str)
                                .unwrap_or("fail")
                                != "continue"
                    })
                }
            } else {
                false
            };
        if pending_post_approval {
            return Err(CoreError::InvalidCommand {
                reason: "pending post human task approval cannot be cancelled".into(),
            });
        }
        let receipt = port
            .cancel_task(context, execution, task_id, reason)
            .await?;
        let mut event = human_task_wake_event(task_id, &receipt);
        event.insert("reason".into(), Value::String(reason.to_owned()));
        self.wake_human_task_waiters(context, execution, &receipt, event)
            .await?;
        Ok((receipt, self.require_view(context, execution).await?))
    }

    /// Expires the task that a node awaits and returns the event that wakes it, or `None` when the
    /// task was already decided.
    pub(crate) async fn expire_human_task_at_deadline(
        &self,
        context: &NodeContext,
        current: &ExecutionView,
        node_id: &str,
    ) -> Result<Option<JsonMap>, CoreError> {
        let Some(task_id) =
            current
                .state
                .subscriptions()
                .active_for(node_id)
                .and_then(|subscription| match &subscription.kind {
                    SubscriptionKind::HumanTask { task_id } => Some(task_id.clone()),
                    _ => None,
                })
        else {
            return Ok(None);
        };
        let port = self.human_task_port()?;
        let execution = context.execution.execution_ref()?;
        let decided = port
            .peek_task(context, &execution, &task_id)
            .await?
            .is_some_and(|task| !matches!(task.state.as_str(), "awaiting" | "expired"));
        if decided {
            return Ok(None);
        }
        let receipt = port.expire_task(context, &execution, &task_id).await?;
        Ok(Some(human_task_wake_event(&task_id, &receipt)))
    }

    pub(super) async fn wake_human_task_waiters(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        receipt: &HumanTaskReceipt,
        event: JsonMap,
    ) -> Result<(), CoreError> {
        let port = self.human_task_port()?;
        let Some(task) = port.peek_task(context, execution, &receipt.task_id).await? else {
            return Ok(());
        };
        let current = self.require_view(context, execution).await?;
        let is_waiting_for_task = current
            .nodes
            .get(&task.node_id)
            .is_some_and(|node| node.status == NodeStatus::Waiting)
            && current
                .state
                .subscriptions()
                .active_for(&task.node_id)
                .is_some_and(|subscription| {
                    matches!(
                        &subscription.kind,
                        SubscriptionKind::HumanTask { task_id }
                            if task_id == &receipt.task_id
                    )
                });
        if !is_waiting_for_task {
            return Ok(());
        }
        let event = CompiledRedaction::for_view(&current)
            .redact(&Value::Object(event))
            .as_object()
            .cloned()
            .unwrap_or_default();
        self.wake_wait(
            context,
            execution,
            &task.node_id,
            WakeReason::HumanTask,
            event,
        )
        .await?;
        Ok(())
    }

    pub async fn list_human_tasks(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Vec<HumanTaskView>, CoreError> {
        self.human_task_port()?.list_tasks(context, execution).await
    }

    pub(super) fn human_task_port(&self) -> Result<&Arc<dyn HumanTaskPort>, CoreError> {
        self.ports
            .human_tasks
            .as_ref()
            .ok_or_else(|| CoreError::AdapterNotConfigured {
                adapter: "human_tasks".into(),
            })
    }
}
