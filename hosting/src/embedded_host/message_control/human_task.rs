use crate::contracts::ports::AuthorizationPermission;
use crate::domain::context::NodeContext;
use crate::embedded_host::conversion;
use crate::protocol_impl::control::{ControlError, ControlErrorCode, ControlRequestContext};
use crate::protocol_impl::flektor_control_v1 as pb;
use serde_json::to_vec;

use super::EmbeddedControlHost;

impl EmbeddedControlHost {
    /// Lists the human tasks of one execution, whatever their state.
    pub(in crate::embedded_host) async fn handle_list_human_tasks(
        &self,
        request_context: ControlRequestContext,
        request: pb::ListHumanTasksRequest,
    ) -> Result<pb::ListHumanTasksResponse, ControlError> {
        let (scope, execution) = Self::request_scope_execution(request.scope, request.execution)?;
        let product_scope = Self::product_scope(&scope)?;
        self.authorize_control_scope(
            &request_context,
            &scope,
            AuthorizationPermission::WorkflowRead,
            "list_human_tasks",
        )
        .await?;
        let tasks = {
            let runtime = self.runtime.read().await;
            runtime.host().ports().human_tasks.clone()
        }
        .ok_or_else(|| {
            ControlError::new(
                ControlErrorCode::Unavailable,
                "human tasks require the human-tasks module",
            )
        })?;
        let mut context = NodeContext::new();
        context.execution.scope = product_scope;
        let views = tasks
            .list_tasks(&context, &execution)
            .await
            .map_err(conversion::core_error)?;
        let tasks_json = to_vec(&views)
            .map_err(|_| ControlError::invalid("human tasks could not be encoded"))?;
        Ok(pb::ListHumanTasksResponse { tasks_json })
    }
}
