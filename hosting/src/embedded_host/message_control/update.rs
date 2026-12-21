use std::sync::Arc;

use crate::contracts::durable_signals::{UpdateCompletion, UpdateRequest, UpdateStatus};
use crate::contracts::ports::{
    AuthorizationPermission, Effects, ExecutionStore, MessageUpdateCompletionCommit,
    TransitionDelta,
};
use crate::domain::context::{NodeContext, ProductScope};
use crate::domain::error::CoreError;
use crate::domain::state::ExecutionView;
use crate::domain::utils::JsonMap;
use crate::domain::workflow::{MessageHandlerContext, MessageHandlerKind, MessageHandlerUpdate};
use crate::engine_core::internal::ExecutionRef as CoreExecutionRef;
use crate::protocol_impl::control::{ControlError, ControlErrorCode, ControlRequestContext};
use crate::protocol_impl::flektor_control_v1 as pb;
use serde_json::{Value, to_vec};
use sha2::{Digest, Sha256};
use tokio::time::timeout;

use super::EmbeddedControlHost;
use super::common::JSON_CONTENT_TYPE;
#[cfg(feature = "code")]
use crate::contracts::durable_record::DurableExecution;
use crate::core_runtime::internal::redaction;

struct GraphUpdateEvaluation;

impl GraphUpdateEvaluation {
    fn resolve(
        view: &ExecutionView,
        operation: &str,
        payload: &Value,
    ) -> Result<Option<UpdateCompletion>, CoreError> {
        if view
            .program
            .as_ref()
            .is_some_and(|program| program.owner_key != "graph")
        {
            return Ok(None);
        }
        let handler = view
            .definition
            .handler(operation, MessageHandlerKind::Update)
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
        let update = handler.update(&handler_context)?;
        Ok(Some(Self::completion(update)))
    }

    fn completion(update: MessageHandlerUpdate) -> UpdateCompletion {
        UpdateCompletion {
            result: Ok(update.result),
            event: update.event,
            context: update.context,
            variables: update.variables,
            metadata: update.metadata,
        }
    }
}

impl EmbeddedControlHost {
    pub(in crate::embedded_host) async fn handle_submit_update(
        &self,
        context: ControlRequestContext,
        request: pb::SubmitUpdateRequest,
    ) -> Result<pb::UpdateReceipt, ControlError> {
        let deadline = Self::message_deadline(request.deadline_ms)?;
        timeout(deadline, async {
            let (scope, execution) =
                Self::request_scope_execution(request.scope, request.execution)?;
            let product_scope = Self::product_scope(&scope)?;
            self.authorize_control_scope(
                &context,
                &scope,
                AuthorizationPermission::WorkflowControl,
                "submit_update",
            )
            .await?;
            let payload = Self::parse_payload(&request.payload, &request.content_type)?;
            Self::validate_idempotency_key(&request.idempotency_key)?;
            Self::validate_component(&request.operation, "update operation")?;

            let target_view = self.message_target_view(&scope, &execution).await?;
            let _permit = self.admit_message(&product_scope, &execution)?;
            let store = self.message_execution_store().await?;
            let context = Self::message_node_context(&execution, &target_view);
            let update_request = UpdateRequest {
                execution: execution.clone(),
                update_id: request.idempotency_key.clone(),
                operation: request.operation.clone(),
                payload: payload.clone(),
            };
            let existing = store
                .lookup_message_update(&product_scope, &update_request)
                .await
                .map_err(Self::message_error)?;
            if existing.is_none() {
                let graph_handler =
                    GraphUpdateEvaluation::resolve(&target_view, &request.operation, &payload)
                        .map_err(Self::message_error)?
                        .is_some();
                if !graph_handler {
                    #[cfg(feature = "code")]
                    {
                        let owner_key = target_view
                            .program
                            .as_ref()
                            .map(|program| program.owner_key.as_str())
                            .ok_or_else(|| {
                                Self::message_error(CoreError::MessageHandlerUnavailable)
                            })?;
                        let snapshot = DurableExecution::message_snapshot(&target_view)
                            .map_err(Self::message_error)?;
                        let handle = { self.runtime.read().await.read_handle() };
                        if !handle.message_handler_declared(
                            owner_key,
                            MessageHandlerKind::Update,
                            &target_view.metadata.workflow_id,
                            &target_view.metadata.version,
                            &request.operation,
                        ) {
                            return Err(Self::message_error(CoreError::MessageHandlerUnavailable));
                        }
                        handle
                            .validate_message_update_handler(
                                owner_key,
                                &snapshot,
                                &request.operation,
                                &payload,
                            )
                            .map_err(Self::message_error)?;
                    }
                    #[cfg(not(feature = "code"))]
                    return Err(Self::message_error(CoreError::MessageHandlerUnavailable));
                }
            }
            let scope_limit = self
                .runtime_config
                .try_integer_at("server.maxInflightMessagesPerScope")
                .unwrap_or(self.server.max_inflight_messages_per_scope);
            let execution_limit = self
                .runtime_config
                .try_integer_at("server.maxInflightMessagesPerWorkflow")
                .unwrap_or(self.server.max_inflight_messages_per_workflow);
            let admission = match existing {
                Some(admission) => admission,
                None => store
                    .admit_message_update(
                        &context,
                        &product_scope,
                        update_request,
                        execution_limit,
                        scope_limit,
                    )
                    .await
                    .map_err(Self::message_error)?,
            };
            let receipt = admission.receipt;
            if matches!(&receipt.status, UpdateStatus::Accepted)
                && store
                    .claim_message_update(
                        &context,
                        &product_scope,
                        &execution,
                        &request.idempotency_key,
                        deadline,
                    )
                    .await
                    .map_err(Self::message_error)?
            {
                let snapshot = admission.snapshot;
                let completion =
                    match GraphUpdateEvaluation::resolve(&snapshot, &request.operation, &payload) {
                        Ok(Some(completion)) => completion,
                        Ok(None) => {
                            #[cfg(feature = "code")]
                            {
                                let handle = { self.runtime.read().await.read_handle() };
                                let code_result = (|| {
                                    let owner_key = snapshot
                                        .program
                                        .as_ref()
                                        .map(|program| program.owner_key.as_str())
                                        .ok_or(CoreError::MessageHandlerUnavailable)?;
                                    let message_snapshot =
                                        DurableExecution::message_snapshot(&snapshot)?;
                                    if !handle.message_handler_declared(
                                        owner_key,
                                        MessageHandlerKind::Update,
                                        &snapshot.metadata.workflow_id,
                                        &snapshot.metadata.version,
                                        &request.operation,
                                    ) {
                                        return Err(CoreError::MessageHandlerUnavailable);
                                    }
                                    handle.validate_message_update_handler(
                                        owner_key,
                                        &message_snapshot,
                                        &request.operation,
                                        &payload,
                                    )?;
                                    handle.execute_message_update_handler(
                                        owner_key,
                                        &message_snapshot,
                                        &request.operation,
                                        &payload,
                                    )
                                })();
                                code_result.unwrap_or_else(|error| UpdateCompletion {
                                    result: Err(error.to_string()),
                                    event: None,
                                    context: None,
                                    variables: None,
                                    metadata: None,
                                })
                            }
                            #[cfg(not(feature = "code"))]
                            {
                                UpdateCompletion {
                                    result: Err(CoreError::MessageHandlerUnavailable.to_string()),
                                    event: None,
                                    context: None,
                                    variables: None,
                                    metadata: None,
                                }
                            }
                        }
                        Err(error) => UpdateCompletion {
                            result: Err(error.to_string()),
                            event: None,
                            context: None,
                            variables: None,
                            metadata: None,
                        },
                    };
                if let Err(error) = Self::commit_message_update(
                    store.as_ref(),
                    &context,
                    &product_scope,
                    &execution,
                    &request.idempotency_key,
                    snapshot,
                    completion,
                )
                .await
                {
                    let _ = store
                        .release_message_update_claim(
                            &product_scope,
                            &execution,
                            &request.idempotency_key,
                        )
                        .await;
                    return Err(Self::message_error(error));
                }
            }

            Ok(pb::UpdateReceipt {
                update_id: receipt.update_id,
                state: Self::update_state(&receipt.status) as i32,
                duplicate: receipt.duplicate,
                accepted_at: receipt.accepted_at.to_rfc3339(),
                revision: receipt.revision,
            })
        })
        .await
        .map_err(|_| Self::deadline_error())?
    }
    pub(in crate::embedded_host) async fn handle_get_update_result(
        &self,
        context: ControlRequestContext,
        request: pb::GetUpdateResultRequest,
    ) -> Result<pb::UpdateResultResponse, ControlError> {
        let deadline = Self::message_deadline(request.deadline_ms)?;
        timeout(deadline, async {
            let (scope, execution) =
                Self::request_scope_execution(request.scope, request.execution)?;
            let product_scope = Self::product_scope(&scope)?;
            self.authorize_control_scope(
                &context,
                &scope,
                AuthorizationPermission::WorkflowRead,
                "get_update_result",
            )
            .await?;
            Self::validate_idempotency_key(&request.update_id)?;
            let view = self.message_target_view(&scope, &execution).await?;
            let _permit = self.admit_message(&product_scope, &execution)?;
            let result = self
                .message_execution_store()
                .await?
                .message_update_result(&product_scope, &execution, &request.update_id)
                .await
                .map_err(Self::message_error)?
                .ok_or_else(|| Self::message_error(CoreError::MessageUpdateNotFound))?;
            let definition = redaction::definition_map(&view.definition);
            let payload = result
                .result
                .map(|value| redaction::redact_for_api(&value, &definition))
                .map(|value| to_vec(&value))
                .transpose()
                .map_err(|_| {
                    ControlError::new(ControlErrorCode::Internal, "update result encoding failed")
                })?
                .unwrap_or_default();

            Ok(pb::UpdateResultResponse {
                update_id: result.update_id,
                state: Self::update_state(&result.status) as i32,
                payload,
                content_type: JSON_CONTENT_TYPE.into(),
                error: result.error.unwrap_or_default(),
            })
        })
        .await
        .map_err(|_| Self::deadline_error())?
    }
    async fn message_execution_store(&self) -> Result<Arc<dyn ExecutionStore>, ControlError> {
        if self.in_memory {
            return Err(Self::message_error(CoreError::DurableAuthorityRequired));
        }
        self.runtime
            .read()
            .await
            .read_handle()
            .execution_store()
            .ok_or_else(|| Self::message_error(CoreError::DurableAuthorityRequired))
    }

    fn message_node_context(execution: &CoreExecutionRef, view: &ExecutionView) -> NodeContext {
        NodeContext::new().with_execution(execution, "message-update", &view.metadata)
    }

    async fn commit_message_update(
        store: &dyn ExecutionStore,
        context: &NodeContext,
        scope: &ProductScope,
        execution: &CoreExecutionRef,
        update_id: &str,
        before: ExecutionView,
        mut completion: UpdateCompletion,
    ) -> Result<(), CoreError> {
        let mut after = before.clone();
        if completion.result.is_ok() {
            let mut candidate = before.clone();
            match Self::apply_message_update(&mut candidate, &completion) {
                Ok(()) => after = candidate,
                Err(error) => {
                    completion.result = Err(error.to_string());
                    completion.event = None;
                    completion.context = None;
                    completion.variables = None;
                    completion.metadata = None;
                }
            }
        }
        after.revision = before
            .revision
            .checked_add(1)
            .ok_or(CoreError::ExecutionConflict)?;
        after.metadata.now = Some(context.authority_now());
        let transition_id = format!(
            "message_update_{}",
            hex::encode(Sha256::digest(
                format!("{execution}\0{update_id}").as_bytes()
            ))
        );
        let mut delta = TransitionDelta::from_transition(
            &before,
            &after,
            transition_id,
            execution.clone(),
            None,
            None,
            None,
        )?;
        delta.message_update = Some(MessageUpdateCompletionCommit {
            update_id: update_id.to_owned(),
            completion,
        });
        if &before.metadata.scope != scope {
            return Err(CoreError::MessageTargetNotFound);
        }
        store
            .commit_delta(context, delta, Effects::default())
            .await
            .map(|_| ())
    }

    fn apply_message_update(
        view: &mut ExecutionView,
        completion: &UpdateCompletion,
    ) -> Result<(), CoreError> {
        if let Some(event) = &completion.event {
            view.event = Arc::new(Self::message_object(event, "event")?);
        }
        if let Some(context) = &completion.context {
            view.context = Arc::new(Self::message_object(context, "context")?);
        }
        if let Some(variables) = &completion.variables {
            view.variables = Self::message_object(variables, "variables")?.into();
        }
        if let Some(metadata) = &completion.metadata {
            view.metadata.metadata = Self::message_object(metadata, "metadata")?;
        }
        Ok(())
    }

    fn message_object(value: &Value, name: &str) -> Result<JsonMap, CoreError> {
        match value {
            Value::Object(object) => Ok(object.clone().into_iter().collect()),
            _ => Err(CoreError::InvalidCommand {
                reason: format!("message update {name} must evaluate to an object"),
            }),
        }
    }
}
