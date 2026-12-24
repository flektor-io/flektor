use std::sync::Arc;
use std::time::Duration;

use crate::contracts::durable::ExecutionCommandPort;
use crate::contracts::durable_signals::UpdateStatus;
use crate::domain::context::ProductScope;
use crate::domain::error::{CoreError, ErrorPhase};
use crate::domain::state::ExecutionView;
use crate::engine_api::service::protocol::DEFAULT_MAX_PAYLOAD_BYTES;
use crate::engine_core::internal::{ControlScope, ExecutionRef as CoreExecutionRef};
use crate::protocol_impl::control::{ControlError, ControlErrorCode};
use crate::protocol_impl::flektor_control_v1 as pb;
use serde_json::{Value, from_slice};

use super::EmbeddedControlHost;
use crate::embedded_host::{conversion, message_admission::MessageAdmissionPermit};

pub(super) const MAX_MESSAGE_DEADLINE_MS: u64 = 300_000;
const DEFAULT_MESSAGE_DEADLINE_MS: u64 = MAX_MESSAGE_DEADLINE_MS;
pub(super) const JSON_CONTENT_TYPE: &str = "application/json";

impl EmbeddedControlHost {
    pub(super) async fn durable_control_port(
        &self,
    ) -> Result<Arc<dyn ExecutionCommandPort>, ControlError> {
        let control = {
            let runtime = self.runtime.read().await;
            runtime.host().ports().control.clone()
        };
        if self.in_memory {
            return Err(Self::message_error(CoreError::DurableAuthorityRequired));
        }
        control.ok_or_else(|| Self::message_error(CoreError::DurableAuthorityRequired))
    }

    pub(super) async fn message_target_view(
        &self,
        scope: &ControlScope,
        execution: &CoreExecutionRef,
    ) -> Result<ExecutionView, ControlError> {
        let view = self.view(execution).await.map_err(|error| {
            if error.code == ControlErrorCode::NotFound {
                Self::message_error(CoreError::MessageTargetNotFound)
            } else {
                error
            }
        })?;
        conversion::ensure_scope(&view, scope)?;
        if view.status.is_terminal() {
            return Err(Self::message_error(CoreError::MessageTargetTerminal));
        }
        Ok(view)
    }

    pub(super) fn admit_message(
        &self,
        scope: &ProductScope,
        execution: &CoreExecutionRef,
    ) -> Result<MessageAdmissionPermit<'_>, ControlError> {
        let scope_limit = self
            .runtime_config
            .try_integer_at("server.maxInflightMessagesPerScope")
            .unwrap_or(self.server.max_inflight_messages_per_scope);
        let workflow_limit = self
            .runtime_config
            .try_integer_at("server.maxInflightMessagesPerWorkflow")
            .unwrap_or(self.server.max_inflight_messages_per_workflow);
        self.message_admission
            .try_acquire(
                &scope.canonical_key(),
                &execution.execution_id,
                &execution.run_id,
                scope_limit,
                workflow_limit,
            )
            .map_err(Self::message_error)
    }

    pub(super) fn request_scope_execution(
        scope: Option<pb::Scope>,
        execution: Option<pb::ExecutionRef>,
    ) -> Result<(ControlScope, CoreExecutionRef), ControlError> {
        let scope = scope.ok_or_else(|| ControlError::invalid("scope is required"))?;
        let scope = ControlScope {
            organization: scope.organization,
            namespace: scope.project,
            environment: scope.environment,
        };
        scope.validate().map_err(Self::message_error)?;
        let execution = execution.ok_or_else(|| ControlError::invalid("execution is required"))?;
        let execution = CoreExecutionRef::new(execution.execution_id, execution.run_id)
            .map_err(Self::message_error)?;
        Ok((scope, execution))
    }

    pub(super) fn product_scope(scope: &ControlScope) -> Result<ProductScope, ControlError> {
        ProductScope::new(&scope.organization, &scope.namespace, &scope.environment)
            .map_err(Self::message_error)
    }

    pub(super) fn parse_payload(payload: &[u8], content_type: &str) -> Result<Value, ControlError> {
        let max_bytes = DEFAULT_MAX_PAYLOAD_BYTES;
        if payload.len() > max_bytes {
            return Err(Self::message_error(CoreError::MessagePayloadTooLarge {
                max_bytes,
            }));
        }
        if !content_type.eq_ignore_ascii_case(JSON_CONTENT_TYPE) {
            return Err(ControlError::invalid(
                "content_type must be application/json",
            ));
        }
        if payload.is_empty() {
            return Ok(Value::Null);
        }
        from_slice(payload).map_err(|_| ControlError::invalid("payload is not valid JSON"))
    }

    pub(super) fn validate_idempotency_key(value: &str) -> Result<(), ControlError> {
        if value.trim().is_empty() || value.len() > 256 {
            return Err(ControlError::invalid(
                "idempotency_key must contain 1 to 256 UTF-8 bytes",
            ));
        }
        Ok(())
    }

    pub(super) fn validate_component(value: &str, field: &str) -> Result<(), ControlError> {
        if value.trim().is_empty() || value.len() > 256 {
            return Err(ControlError::invalid(format!(
                "{field} must contain 1 to 256 UTF-8 bytes"
            )));
        }
        Ok(())
    }

    pub(super) fn message_deadline(deadline_ms: u64) -> Result<Duration, ControlError> {
        if deadline_ms > MAX_MESSAGE_DEADLINE_MS {
            return Err(ControlError::invalid(
                "deadline_ms must not exceed 300000 milliseconds",
            ));
        }
        Ok(Duration::from_millis(if deadline_ms == 0 {
            DEFAULT_MESSAGE_DEADLINE_MS
        } else {
            deadline_ms
        }))
    }

    pub(super) fn update_state(status: &UpdateStatus) -> pb::UpdateState {
        match status {
            UpdateStatus::Accepted => pb::UpdateState::Accepted,
            UpdateStatus::Completed => pb::UpdateState::Completed,
            UpdateStatus::Failed => pb::UpdateState::Failed,
        }
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "Error adapters are passed directly to map_err"
    )]
    pub(super) fn message_error(error: CoreError) -> ControlError {
        ControlError::from_core(&error, ErrorPhase::Dispatch)
    }

    pub(super) fn deadline_error() -> ControlError {
        ControlError::new(
            ControlErrorCode::DeadlineExceeded,
            "message deadline expired",
        )
    }
}
