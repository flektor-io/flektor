use crate::contracts::durable_signals::{SignalConflict, SignalRequest};
use crate::contracts::ports::{
    AuthorizationPermission, EventEnvelope, EventIngressRequest, EventIngressScope, OpenWait,
    SignalIngressRequest,
};
use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use crate::domain::state::ExecutionView;
use crate::domain::utils::JsonMap;
use crate::domain::workflow::{
    MessageHandlerContext, MessageHandlerDefinition, MessageHandlerKind,
};
use crate::engine_core::internal::ExecutionRef as CoreExecutionRef;
use crate::protocol_impl::control::{ControlError, ControlRequestContext};
use crate::protocol_impl::flektor_control_v1 as pb;
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::time::timeout;

use super::EmbeddedControlHost;

pub(super) struct SignalIngressDelivery {
    pub(super) node: String,
    pub(super) event_name: String,
    pub(super) correlation_key: String,
    pub(super) payload: JsonMap,
}

pub(super) struct GraphSignalDelivery;
#[cfg(feature = "code")]
pub(super) struct CodeSignalDelivery;

impl EmbeddedControlHost {
    pub(in crate::embedded_host) async fn handle_send_signal(
        &self,
        context: ControlRequestContext,
        request: pb::SendSignalRequest,
    ) -> Result<pb::SignalReceipt, ControlError> {
        let deadline = Self::message_deadline(request.deadline_ms)?;
        timeout(deadline, async {
            let (scope, execution) =
                Self::request_scope_execution(request.scope, request.execution)?;
            let product_scope = Self::product_scope(&scope)?;
            self.authorize_control_scope(
                &context,
                &scope,
                AuthorizationPermission::WorkflowControl,
                "send_signal",
            )
            .await?;
            let payload = Self::parse_payload(&request.payload, &request.content_type)?;
            Self::validate_idempotency_key(&request.idempotency_key)?;
            Self::validate_component(&request.name, "signal name")?;
            if self.in_memory {
                return Err(Self::message_error(CoreError::DurableAuthorityRequired));
            }

            let target_view = self.message_target_view(&scope, &execution).await?;
            let runtime = self.runtime.read().await;
            let open_waits = runtime
                .list_open_waits(&target_view.execution)
                .await
                .map_err(Self::message_error)?;
            let graph_delivery =
                GraphSignalDelivery::resolve(&target_view, &request.name, &payload, &open_waits)
                    .map_err(Self::message_error)?;
            #[cfg(feature = "code")]
            let code_delivery = {
                let declared = target_view.program.as_ref().is_some_and(|program| {
                    program.owner_key != "graph"
                        && runtime.read_handle().signal_handler_declared(
                            &program.owner_key,
                            &target_view.metadata.workflow_id,
                            &target_view.metadata.version,
                            &request.name,
                        )
                });
                CodeSignalDelivery::resolve(&target_view, &request.name, &payload, declared)
                    .map_err(Self::message_error)?
            };
            #[cfg(not(feature = "code"))]
            let code_delivery = if target_view
                .program
                .as_ref()
                .is_some_and(|program| program.owner_key != "graph")
            {
                return Err(Self::message_error(CoreError::MessageHandlerUnavailable));
            } else {
                None
            };
            let signal_delivery = graph_delivery.or(code_delivery);
            drop(runtime);
            let _permit = self.admit_message(&product_scope, &execution)?;
            let signal = SignalRequest {
                execution: execution.clone(),
                request_id: request.idempotency_key.clone(),
                name: request.name.clone(),
                handler_node: signal_delivery
                    .as_ref()
                    .map(|delivery| delivery.node.clone()),
                payload: payload.clone(),
                on_conflict: SignalConflict::Enqueue,
            };
            let receipt = if let Some(delivery) = signal_delivery {
                let event_ingress = {
                    self.runtime
                        .read()
                        .await
                        .host()
                        .ports()
                        .event_ingress
                        .clone()
                }
                .ok_or_else(|| Self::message_error(CoreError::DurableAuthorityRequired))?;
                event_ingress
                    .publish_signal(
                        &NodeContext::new(),
                        SignalIngressRequest {
                            signal,
                            ingress: EventIngressRequest {
                                scope: EventIngressScope {
                                    namespace: scope.namespace,
                                    environment: scope.environment,
                                },
                                event: EventEnvelope {
                                    event_type: delivery.event_name,
                                    payload: delivery.payload,
                                    event_id: GraphSignalDelivery::event_id(
                                        &target_view.execution,
                                        &request.idempotency_key,
                                    ),
                                    scope: Some(product_scope),
                                    correlation_key: delivery.correlation_key,
                                    ..EventEnvelope::default()
                                },
                                target_execution: Some(target_view.execution.clone()),
                                target_node: Some(delivery.node),
                                source_identity: None,
                                event_catalog_digest: target_view
                                    .definition
                                    .event_catalog
                                    .as_ref()
                                    .map(|catalog| catalog.digest.clone()),
                            },
                        },
                    )
                    .await
                    .map_err(Self::message_error)?
            } else {
                self.durable_control_port()
                    .await?
                    .signal(signal)
                    .await
                    .map_err(Self::message_error)?
            };

            Ok(pb::SignalReceipt {
                signal_id: receipt.request_id,
                accepted: receipt.accepted,
                duplicate: receipt.duplicate,
                sequence: receipt.sequence,
                accepted_at: receipt.accepted_at.to_rfc3339(),
                revision: receipt.revision,
            })
        })
        .await
        .map_err(|_| Self::deadline_error())?
    }
}

impl GraphSignalDelivery {
    pub(super) fn event_id(execution: &CoreExecutionRef, request_id: &str) -> String {
        let material = format!(
            "{}\0{}\0{}",
            execution.execution_id, execution.run_id, request_id
        );
        format!(
            "signal_{}",
            hex::encode(Sha256::digest(material.as_bytes()))
        )
    }

    pub(super) fn resolve(
        view: &ExecutionView,
        name: &str,
        payload: &Value,
        open_waits: &[OpenWait],
    ) -> Result<Option<SignalIngressDelivery>, CoreError> {
        if view
            .program
            .as_ref()
            .is_some_and(|program| program.owner_key != "graph")
        {
            return Ok(None);
        }
        let handler = view
            .definition
            .handler(name, MessageHandlerKind::Signal)
            .ok_or(CoreError::MessageHandlerUnavailable)?;
        let MessageHandlerDefinition::Signal { node, .. } = handler else {
            return Err(CoreError::MessageHandlerUnavailable);
        };
        let wait = open_waits.iter().find(|wait| wait.node == *node);
        let definition = view
            .definition
            .nodes
            .iter()
            .find(|candidate| candidate.id == *node)
            .ok_or(CoreError::MessageHandlerUnavailable)?;
        let event_name = wait
            .map(|wait| wait.event.clone())
            .or_else(|| {
                definition
                    .input
                    .get("eventName")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            })
            .filter(|event| !event.trim().is_empty())
            .ok_or(CoreError::MessageHandlerUnavailable)?;
        let correlation_key = wait
            .map(|wait| wait.correlation.clone())
            .or_else(|| {
                definition
                    .input
                    .get("correlationKey")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            })
            .filter(|key| !key.trim().is_empty())
            .ok_or(CoreError::MessageHandlerUnavailable)?;
        let event = Value::Object(view.event.as_ref().clone());
        let context_value = Value::Object(view.context.as_ref().clone());
        let variables = Value::Object((*view.variables).clone());
        let metadata = Value::Object(view.metadata.metadata.clone());
        let handler_context = MessageHandlerContext {
            payload,
            event: &event,
            context: &context_value,
            variables: &variables,
            metadata: &metadata,
        };
        let delivered_payload = handler.signal_payload(&handler_context)?;
        let Value::Object(payload) = delivered_payload else {
            return Err(CoreError::InvalidCommand {
                reason: "Graph signal handler payload must evaluate to an object".into(),
            });
        };
        if let Some(catalog) = &view.definition.event_catalog {
            catalog
                .validate_payload(&event_name, &payload)
                .map_err(|error| CoreError::InvalidCommand {
                    reason: error.to_string(),
                })?;
        }
        Ok(Some(SignalIngressDelivery {
            node: node.clone(),
            event_name,
            correlation_key,
            payload,
        }))
    }
}

#[cfg(feature = "code")]
impl CodeSignalDelivery {
    pub(super) fn resolve(
        view: &ExecutionView,
        name: &str,
        payload: &Value,
        declared: bool,
    ) -> Result<Option<SignalIngressDelivery>, CoreError> {
        if !view
            .program
            .as_ref()
            .is_some_and(|program| program.owner_key != "graph")
        {
            return Ok(None);
        }
        if !declared {
            return Err(CoreError::MessageHandlerUnavailable);
        }
        let node = view
            .definition
            .workflow
            .entry
            .first()
            .cloned()
            .ok_or(CoreError::MessageHandlerUnavailable)?;
        let payload = match payload {
            Value::Object(payload) => payload.clone(),
            value => JsonMap::from_iter([("value".into(), value.clone())]),
        };
        Ok(Some(SignalIngressDelivery {
            node,
            event_name: "flektor.code.signal".into(),
            correlation_key: name.into(),
            payload,
        }))
    }
}
