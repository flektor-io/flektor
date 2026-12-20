//! Basic lifecycle commands for loading, cancelling, and terminating executions.

use crate::contracts::ports::{
    ExecutionDeliveryView, ExecutionScanCursor, MAX_EXECUTION_SCAN_PAGE_SIZE,
};
use crate::domain::state::Job;
use crate::engine::{CoreError, Engine, ExecutionRef, ExecutionView, NodeContext, WorkflowStatus};
use crate::telemetry::Metrics;
use std::collections::{BTreeSet, VecDeque};

impl Engine {
    pub async fn load(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Option<ExecutionView>, CoreError> {
        let snapshot = self.load_for_delivery(context, execution).await?;
        if let Some(snapshot) = &snapshot {
            snapshot.validate_incidents()?;
            self.validate_execution_pins(snapshot).await?;
        }
        Ok(snapshot)
    }

    pub(crate) async fn load_for_delivery(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Option<ExecutionView>, CoreError> {
        let lookup_context = context.with_execution(
            execution,
            &context.execution.invocation_id,
            &context.execution,
        );
        let load_started = self.execution_platform.monotonic_now();
        let snapshot = self.store.load(&lookup_context, execution).await?;
        if let Some(snapshot) = &snapshot {
            snapshot.validate_incidents()?;
            Metrics::store_load_observed(
                load_started.elapsed(),
                snapshot.timeline.len(),
                snapshot.nodes.len(),
            );
        }
        Ok(snapshot)
    }

    /// Loads the facts a worker checks around a job delivery without cloning the complete view.
    pub(crate) async fn load_delivery_view(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Option<ExecutionDeliveryView>, CoreError> {
        let lookup_context = context.with_execution(
            execution,
            &context.execution.invocation_id,
            &context.execution,
        );
        let load_started = self.execution_platform.monotonic_now();
        let view = self
            .store
            .load_delivery_view(&lookup_context, execution)
            .await?;
        if view.is_some() {
            Metrics::store_load_observed(load_started.elapsed(), 0, 0);
        }
        Ok(view)
    }

    pub async fn cancel(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        reason: impl Into<String>,
    ) -> Result<ExecutionView, CoreError> {
        let reason = reason.into();
        let cancelled = self
            .control_execution(
                context,
                execution,
                WorkflowStatus::Cancelled,
                reason.clone(),
                true,
            )
            .await?;
        if cancelled.control.cancellation_requested || cancelled.status == WorkflowStatus::Cancelled
        {
            self.cancel_workflow_call_descendants(context, execution, &reason)
                .await?;
        }
        Ok(cancelled)
    }

    async fn cancel_workflow_call_descendants(
        &self,
        context: &NodeContext,
        root: &ExecutionRef,
        reason: &str,
    ) -> Result<(), CoreError> {
        let mut pending = VecDeque::from([root.clone()]);
        let mut visited = BTreeSet::from([(root.execution_id.clone(), root.run_id.clone())]);
        while let Some(parent) = pending.pop_front() {
            let mut cursor: Option<ExecutionScanCursor> = None;
            loop {
                let page = self
                    .store
                    .list_workflow_call_child_page(
                        context,
                        &parent,
                        cursor.as_ref(),
                        MAX_EXECUTION_SCAN_PAGE_SIZE,
                    )
                    .await?;
                if page.executions.is_empty() && page.next_cursor.is_some() {
                    return Err(CoreError::Store {
                        reason: "workflow-call child scan advanced without returning executions"
                            .into(),
                    });
                }
                for child in page.executions {
                    let child_ref = child.execution;
                    let identity = (child_ref.execution_id.clone(), child_ref.run_id.clone());
                    if visited.insert(identity) {
                        match self
                            .control_execution(
                                context,
                                &child_ref,
                                WorkflowStatus::Cancelled,
                                reason.to_owned(),
                                false,
                            )
                            .await
                        {
                            Ok(_) | Err(CoreError::ExecutionNotFound) => {}
                            Err(error) => return Err(error),
                        }
                        pending.push_back(child_ref);
                    }
                }
                let Some(next_cursor) = page.next_cursor else {
                    break;
                };
                if cursor.as_ref() == Some(&next_cursor) {
                    return Err(CoreError::Store {
                        reason: "workflow-call child scan did not advance its cursor".into(),
                    });
                }
                cursor = Some(next_cursor);
            }
        }
        Ok(())
    }

    pub(crate) async fn handle_workflow_call_cancellation_job(
        &self,
        context: &NodeContext,
        job: &Job,
    ) -> Result<(), CoreError> {
        let Some(parent) = self.load_for_delivery(context, &job.execution).await? else {
            return Err(CoreError::ExecutionNotFound);
        };
        if !parent.control.cancellation_requested && parent.status != WorkflowStatus::Cancelled {
            return Ok(());
        }
        let reason = if parent.control.cancellation_reason.is_empty() {
            "workflow-call parent was cancelled"
        } else {
            parent.control.cancellation_reason.as_str()
        };
        self.cancel_workflow_call_descendants(context, &job.execution, reason)
            .await
    }

    pub async fn terminate(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        reason: impl Into<String>,
    ) -> Result<ExecutionView, CoreError> {
        self.control_execution(
            context,
            execution,
            WorkflowStatus::Failed,
            reason.into(),
            false,
        )
        .await
    }
}
