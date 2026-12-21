use crate::contracts::durable_signals::QueryResult;
use crate::contracts::ports::AuthorizationPermission;
use crate::domain::error::CoreError;
use crate::domain::state::ExecutionView;
use crate::domain::workflow::{MessageHandlerContext, MessageHandlerKind};
use crate::protocol_impl::control::{ControlError, ControlErrorCode, ControlRequestContext};
use crate::protocol_impl::flektor_control_v1 as pb;
use serde_json::{Value, to_vec};
use tokio::time::timeout;

use super::EmbeddedControlHost;
use super::common::JSON_CONTENT_TYPE;
#[cfg(feature = "code")]
use crate::contracts::durable_record::DurableExecution;
use crate::core_runtime::internal::redaction;

pub(super) struct GraphQueryEvaluation;

impl EmbeddedControlHost {
    pub(in crate::embedded_host) async fn handle_query_execution(
        &self,
        context: ControlRequestContext,
        request: pb::QueryExecutionRequest,
    ) -> Result<pb::QueryResponse, ControlError> {
        let deadline = Self::message_deadline(request.deadline_ms)?;
        timeout(deadline, async {
            let (scope, execution) =
                Self::request_scope_execution(request.scope, request.execution)?;
            let product_scope = Self::product_scope(&scope)?;
            self.authorize_control_scope(
                &context,
                &scope,
                AuthorizationPermission::WorkflowRead,
                "query_execution",
            )
            .await?;
            let payload = Self::parse_payload(&request.payload, &request.content_type)?;
            Self::validate_component(&request.operation, "query operation")?;

            let view = self.message_target_view(&scope, &execution).await?;
            let _permit = self.admit_message(&product_scope, &execution)?;
            let result = if let Some(result) =
                GraphQueryEvaluation::resolve(&view, &request.operation, &payload)
                    .map_err(Self::message_error)?
            {
                result
            } else {
                #[cfg(feature = "code")]
                {
                    let owner_key = view
                        .program
                        .as_ref()
                        .map(|program| program.owner_key.as_str())
                        .ok_or_else(|| Self::message_error(CoreError::MessageHandlerUnavailable))?;
                    let snapshot =
                        DurableExecution::message_snapshot(&view).map_err(Self::message_error)?;
                    let handle = { self.runtime.read().await.read_handle() };
                    if !handle.message_handler_declared(
                        owner_key,
                        MessageHandlerKind::Query,
                        &view.metadata.workflow_id,
                        &view.metadata.version,
                        &request.operation,
                    ) {
                        return Err(Self::message_error(CoreError::MessageHandlerUnavailable));
                    }
                    let value = handle
                        .query_message_handler(owner_key, &snapshot, &request.operation, &payload)
                        .map_err(Self::message_error)?;
                    let definition = redaction::definition_map(&view.definition);
                    let observed_revision = u64::try_from(view.revision).map_err(|_| {
                        Self::message_error(CoreError::InvalidCommand {
                            reason: "execution revision is negative".into(),
                        })
                    })?;
                    QueryResult {
                        value: redaction::redact_for_api(&value, &definition),
                        observed_revision,
                    }
                }
                #[cfg(not(feature = "code"))]
                {
                    return Err(Self::message_error(CoreError::MessageHandlerUnavailable));
                }
            };
            let payload = to_vec(&result.value).map_err(|_| {
                ControlError::new(ControlErrorCode::Internal, "query result encoding failed")
            })?;

            Ok(pb::QueryResponse {
                payload,
                content_type: JSON_CONTENT_TYPE.into(),
                observed_revision: result.observed_revision,
                consistency: pb::QueryConsistency::SnapshotCommitted as i32,
            })
        })
        .await
        .map_err(|_| Self::deadline_error())?
    }
}

impl GraphQueryEvaluation {
    pub(super) fn resolve(
        view: &ExecutionView,
        operation: &str,
        payload: &Value,
    ) -> Result<Option<QueryResult>, CoreError> {
        if view
            .program
            .as_ref()
            .is_some_and(|program| program.owner_key != "graph")
        {
            return Ok(None);
        }
        let handler = view
            .definition
            .handler(operation, MessageHandlerKind::Query)
            .ok_or(CoreError::MessageHandlerUnavailable)?;
        let event = Value::Object(view.event.as_ref().clone());
        let context = Value::Object(view.context.as_ref().clone());
        let variables = Value::Object((*view.variables).clone());
        let metadata = Value::Object(view.metadata.metadata.clone());
        let handler_context = MessageHandlerContext {
            payload,
            event: &event,
            context: &context,
            variables: &variables,
            metadata: &metadata,
        };
        let result = handler.query_result(&handler_context)?;
        let definition = redaction::definition_map(&view.definition);
        let observed_revision =
            u64::try_from(view.revision).map_err(|_| CoreError::InvalidCommand {
                reason: "execution revision is negative".into(),
            })?;
        Ok(Some(QueryResult {
            value: redaction::redact_for_api(&result, &definition),
            observed_revision,
        }))
    }
}
