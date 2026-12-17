//! Durable execution control and restart methods exposed by the worker.

use crate::contracts::ports::{AuthorizationPermission, QueueControlReceipt, QueueControlRequest};
use crate::control::BreakpointResumeMode;
use crate::domain::context::{ExecutionRef, NodeContext, ProfileSelector};
use crate::domain::error::CoreError;
use crate::domain::node::WakeReason;
use crate::domain::runtime::PinnedProtocol;
use crate::domain::state::{
    ExecutionPins, ExecutionView, HumanTaskCompletion, HumanTaskReceipt, HumanTaskView,
};
use crate::domain::utils::JsonMap;
use crate::domain::utils::Version;
use crate::domain::workflow::{MigrationBlocker, WorkflowDocument};
use crate::restart::{
    PreviewToken, RestartAsNewSelector, RestartPreview, RestartReceipt, RestartRequest,
};
use crate::worker::r#loop::Orchestrator;

impl Orchestrator {
    pub fn plan_migration_pins(
        &self,
        definition: &WorkflowDocument,
        protocol: Option<PinnedProtocol>,
    ) -> Result<(ExecutionPins, Vec<MigrationBlocker>), CoreError> {
        self.engine.plan_migration_pins(definition, protocol)
    }

    pub async fn cancel(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        reason: impl Into<String>,
    ) -> Result<ExecutionView, CoreError> {
        self.authorize(
            &context.execution,
            AuthorizationPermission::WorkflowControl,
            "execution",
            &execution.execution_id,
        )
        .await?;
        self.engine.cancel(context, execution, reason).await
    }

    pub async fn terminate(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        reason: impl Into<String>,
    ) -> Result<ExecutionView, CoreError> {
        self.authorize(
            &context.execution,
            AuthorizationPermission::WorkflowControl,
            "execution",
            &execution.execution_id,
        )
        .await?;
        self.engine.terminate(context, execution, reason).await
    }

    pub async fn pause(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        reason: impl Into<String>,
    ) -> Result<ExecutionView, CoreError> {
        self.authorize(
            &context.execution,
            AuthorizationPermission::WorkflowControl,
            "execution",
            &execution.execution_id,
        )
        .await?;
        self.engine.pause(context, execution, reason).await
    }

    pub async fn resume(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<ExecutionView, CoreError> {
        self.authorize(
            &context.execution,
            AuthorizationPermission::WorkflowControl,
            "execution",
            &execution.execution_id,
        )
        .await?;
        self.engine.resume(context, execution).await
    }

    pub async fn load_for_repin(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Option<ExecutionView>, CoreError> {
        self.authorize(
            &context.execution,
            AuthorizationPermission::ExecutionRepin,
            "execution",
            &execution.execution_id,
        )
        .await?;
        self.engine.load_for_delivery(context, execution).await
    }

    pub async fn repin_execution(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        expected_revision: i64,
    ) -> Result<ExecutionView, CoreError> {
        self.authorize(
            &context.execution,
            AuthorizationPermission::ExecutionRepin,
            "execution",
            &execution.execution_id,
        )
        .await?;
        self.engine
            .repin_execution(context, execution, expected_revision)
            .await
    }

    pub async fn rerun(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        from_node: &str,
    ) -> Result<ExecutionView, CoreError> {
        self.authorize(
            &context.execution,
            AuthorizationPermission::WorkflowControl,
            "execution",
            &execution.execution_id,
        )
        .await?;
        self.engine.rerun(context, execution, from_node).await
    }

    pub async fn validate_rerun_from(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        from_node: &str,
    ) -> Result<(), CoreError> {
        self.engine
            .validate_rerun_from(context, execution, from_node)
            .await
    }

    pub async fn resume_from_breakpoint(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        node_id: &str,
        mode: BreakpointResumeMode,
        reason: impl Into<String>,
    ) -> Result<ExecutionView, CoreError> {
        self.authorize(
            &context.execution,
            AuthorizationPermission::WorkflowControl,
            "execution",
            &execution.execution_id,
        )
        .await?;
        self.engine
            .resume_from_breakpoint(context, execution, node_id, mode, reason.into())
            .await
    }

    pub async fn preview_restart(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        up_to_sequence: u64,
        target_definition: Option<WorkflowDocument>,
        target_version: Option<Version>,
        profile_override: Option<ProfileSelector>,
    ) -> Result<RestartPreview, CoreError> {
        self.authorize(
            &context.execution,
            AuthorizationPermission::WorkflowControl,
            "execution",
            &execution.execution_id,
        )
        .await?;
        self.engine
            .preview_restart(
                context,
                execution,
                up_to_sequence,
                target_definition,
                target_version,
                profile_override,
            )
            .await
    }

    pub async fn restart_from_prefix(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        request: RestartRequest,
    ) -> Result<ExecutionView, CoreError> {
        self.authorize(
            &context.execution,
            AuthorizationPermission::WorkflowControl,
            "execution",
            &execution.execution_id,
        )
        .await?;
        self.engine
            .restart_from_prefix(context, execution, request)
            .await
    }

    pub async fn restart_as_new(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        selector: RestartAsNewSelector,
        target_definition: Option<WorkflowDocument>,
        target_version: Option<Version>,
        reason: impl Into<String>,
    ) -> Result<RestartReceipt, CoreError> {
        self.authorize(
            &context.execution,
            AuthorizationPermission::WorkflowControl,
            "execution",
            &execution.execution_id,
        )
        .await?;
        self.engine
            .restart_as_new(
                context,
                execution,
                selector,
                target_definition,
                target_version,
                reason.into(),
            )
            .await
    }

    pub async fn validate_restart_as_new(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        selector: RestartAsNewSelector,
        target_definition: Option<WorkflowDocument>,
        target_version: Option<Version>,
    ) -> Result<(), CoreError> {
        self.engine
            .validate_restart_as_new(
                context,
                execution,
                selector,
                target_definition,
                target_version,
            )
            .await
    }

    pub async fn reset_to_point(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        up_to_sequence: u64,
        preview_token: PreviewToken,
        reason: impl Into<String>,
    ) -> Result<ExecutionView, CoreError> {
        self.authorize(
            &context.execution,
            AuthorizationPermission::WorkflowControl,
            "execution",
            &execution.execution_id,
        )
        .await?;
        self.engine
            .reset_to_point(
                context,
                execution,
                up_to_sequence,
                preview_token,
                reason.into(),
            )
            .await
    }

    pub async fn wake_wait(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        node_id: &str,
        reason: WakeReason,
        payload: JsonMap,
    ) -> Result<ExecutionView, CoreError> {
        self.authorize(
            &context.execution,
            AuthorizationPermission::WorkflowControl,
            "execution",
            &execution.execution_id,
        )
        .await?;
        self.engine
            .wake_wait(context, execution, node_id, reason, payload)
            .await
    }

    pub async fn complete_human_task(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
        completion: HumanTaskCompletion,
    ) -> Result<(HumanTaskReceipt, ExecutionView), CoreError> {
        self.authorize(
            &context.execution,
            AuthorizationPermission::HumanTaskControl,
            "human_task",
            task_id,
        )
        .await?;
        self.engine
            .complete_human_task(context, execution, task_id, completion)
            .await
    }

    pub async fn reject_human_task(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
        completion: HumanTaskCompletion,
    ) -> Result<(HumanTaskReceipt, ExecutionView), CoreError> {
        self.authorize(
            &context.execution,
            AuthorizationPermission::HumanTaskControl,
            "human_task",
            task_id,
        )
        .await?;
        self.engine
            .reject_human_task(context, execution, task_id, completion)
            .await
    }

    pub async fn cancel_human_task(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
        reason: &str,
    ) -> Result<(HumanTaskReceipt, ExecutionView), CoreError> {
        self.authorize(
            &context.execution,
            AuthorizationPermission::HumanTaskControl,
            "human_task",
            task_id,
        )
        .await?;
        self.engine
            .cancel_human_task(context, execution, task_id, reason)
            .await
    }

    pub async fn list_human_tasks(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Vec<HumanTaskView>, CoreError> {
        self.authorize(
            &context.execution,
            AuthorizationPermission::WorkflowRead,
            "execution",
            &execution.execution_id,
        )
        .await?;
        self.engine.list_human_tasks(context, execution).await
    }

    pub async fn resume_saga(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<ExecutionView, CoreError> {
        self.authorize(
            &context.execution,
            AuthorizationPermission::WorkflowControl,
            "execution",
            &execution.execution_id,
        )
        .await?;
        self.engine.resume_saga(context, execution).await
    }

    pub async fn control_queue_item(
        &self,
        context: &NodeContext,
        request: QueueControlRequest,
    ) -> Result<QueueControlReceipt, CoreError> {
        self.authorize(
            &context.execution,
            AuthorizationPermission::QueueControl,
            "queue_item",
            &request.item_id,
        )
        .await?;
        self.engine.control_queue_item(context, request).await
    }
}
