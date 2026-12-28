use std::time::Duration;

use crate::contracts::ports::AuthorizationPermission;
use crate::domain::context::{NodeContext, ProductScope};
use crate::domain::error::{CoreError, ErrorCode, ErrorPhase};
use crate::domain::node::PromiseRef as DomainPromiseRef;
use crate::domain::state::{ErrorEvent, PromiseReceipt, PromiseState, PromiseToken, PromiseView};
use crate::engine_core::internal::{ControlScope, FlektorError};
use crate::protocol_impl::control::{ControlError, ControlErrorCode, ControlRequestContext};
use crate::protocol_impl::flektor_control_v1 as pb;
use crate::protocol_impl::flektor_control_v1::settle_promise_request::Outcome;
use serde_json::{Value, from_slice, json, to_vec};
use sha2::{Digest, Sha256};
use tokio::time::timeout;

use super::EmbeddedControlHost;
use crate::domain::utils::CanonicalJson;
use crate::embedded_host::message_control::common::MAX_MESSAGE_DEADLINE_MS;
use crate::engine_api::service::protocol::DEFAULT_MAX_PAYLOAD_BYTES;

pub(super) struct PromiseCallback;

impl PromiseCallback {
    fn deadline(requested_ms: u64, maximum_ms: u64) -> Result<Duration, ControlError> {
        if requested_ms > maximum_ms {
            return Err(ControlError::invalid(
                "deadline_ms exceeds the configured promise callback limit",
            ));
        }
        Ok(Duration::from_millis(if requested_ms == 0 {
            maximum_ms
        } else {
            requested_ms
        }))
    }

    fn context(scope: &ProductScope) -> NodeContext {
        let mut context = NodeContext::new();
        context.execution.scope.clone_from(scope);
        context
    }

    fn digest(outcome: &Value) -> Result<String, ControlError> {
        let bytes = CanonicalJson::to_vec(outcome).map_err(|_| {
            ControlError::invalid("promise settlement value is outside the canonical JSON profile")
        })?;
        Ok(format!("sha256:{}", hex::encode(Sha256::digest(bytes))))
    }

    fn error_event(error: pb::PromiseError) -> Result<ErrorEvent, ControlError> {
        if error.message.len() > 1024 {
            return Err(ControlError::invalid(
                "promise rejection message exceeds 1024 bytes",
            ));
        }
        let code: ErrorCode = serde_json::from_value(Value::String(error.code))
            .map_err(|_| ControlError::invalid("promise rejection code is invalid"))?;
        Ok(ErrorEvent {
            code,
            phase: ErrorPhase::NodeRun,
            message: error.message,
            attempt: 0,
            behavior: None,
            next_attempt_at: None,
            details: Default::default(),
        })
    }

    fn outcome(
        request: &pb::SettlePromiseRequest,
        max_payload_bytes: usize,
    ) -> Result<(Outcome, String), ControlError> {
        let outcome = request
            .outcome
            .clone()
            .ok_or_else(|| ControlError::invalid("promise settlement outcome is required"))?;
        let (outcome_digest, operation) = match &outcome {
            Outcome::ValueJson(bytes) => {
                if bytes.len() > max_payload_bytes {
                    return Err(Self::payload_too_large());
                }
                let value: Value = from_slice(bytes).map_err(|_| {
                    ControlError::invalid("promise settlement value is invalid JSON")
                })?;
                (
                    Self::digest(&json!({"kind": "resolve", "value": value}))?,
                    "resolve".into(),
                )
            }
            Outcome::Error(error) => {
                if error.message.len() > 1024 {
                    return Err(ControlError::invalid(
                        "promise rejection message exceeds 1024 bytes",
                    ));
                }
                let value = json!({
                    "kind": "reject",
                    "error": {
                        "code": error.code,
                        "message": error.message,
                    },
                });
                let encoded = to_vec(&value).map_err(|_| {
                    ControlError::new(
                        ControlErrorCode::Internal,
                        "promise settlement digest could not be computed",
                    )
                })?;
                if encoded.len() > max_payload_bytes {
                    return Err(Self::payload_too_large());
                }
                (Self::digest(&value)?, "reject".into())
            }
        };
        if outcome_digest != request.content_digest {
            return Err(ControlError::invalid(
                "promise settlement content digest does not match its outcome",
            ));
        }
        Ok((outcome, operation))
    }

    fn promise_ref(promise: DomainPromiseRef) -> pb::PromiseRef {
        pb::PromiseRef {
            execution: Some(pb::ExecutionRef {
                execution_id: promise.execution.execution_id.to_string(),
                run_id: promise.execution.run_id.to_string(),
            }),
            name: promise.name,
        }
    }

    fn receipt(receipt: PromiseReceipt, state: pb::PromiseStatus) -> pb::SettlePromiseResponse {
        pb::SettlePromiseResponse {
            promise: Some(Self::promise_ref(receipt.promise)),
            duplicate: receipt.duplicate,
            state: state as i32,
            waiter_count: u32::try_from(receipt.waiters.len()).unwrap_or(u32::MAX),
        }
    }

    fn typed_error(
        transport_code: ControlErrorCode,
        error_code: ErrorCode,
        message: &'static str,
    ) -> ControlError {
        let mut error = ControlError::new(transport_code, message);
        let mut envelope = FlektorError::new(error_code, ErrorPhase::Dispatch, message);
        envelope.sanitize_for_boundary();
        error.message.clone_from(&envelope.message);
        error.envelope = Box::new(envelope);
        error
    }

    fn payload_too_large() -> ControlError {
        Self::typed_error(
            ControlErrorCode::ResourceExhausted,
            ErrorCode::PayloadTooLarge,
            "promise settlement value exceeds the configured payload limit",
        )
    }

    fn rate_limited() -> ControlError {
        Self::typed_error(
            ControlErrorCode::ResourceExhausted,
            ErrorCode::PromiseRateLimited,
            "promise callback rate limit exceeded",
        )
    }

    fn settle_error(error: CoreError) -> ControlError {
        match error {
            CoreError::PromiseUnauthorized
            | CoreError::PromiseNotFound
            | CoreError::PromiseExpired => Self::typed_error(
                ControlErrorCode::Conflict,
                ErrorCode::PromiseNotSettleable,
                "promise is not settleable",
            ),
            CoreError::AdapterNotConfigured { .. } | CoreError::DurableAuthorityRequired => {
                Self::typed_error(
                    ControlErrorCode::Unavailable,
                    ErrorCode::PromiseDurabilityUnavailable,
                    "durable promise settlement is unavailable",
                )
            }
            other => ControlError::from_core(&other, ErrorPhase::Dispatch),
        }
    }

    fn state(view: PromiseView) -> Result<pb::GetPromiseResponse, ControlError> {
        let mut response = pb::GetPromiseResponse {
            promise: Some(Self::promise_ref(view.promise)),
            state: pb::PromiseStatus::Unspecified as i32,
            created_at: view.created_at.to_rfc3339(),
            expires_at: view
                .expires_at
                .map_or_else(String::new, |value| value.to_rfc3339()),
            value_json: Vec::new(),
            error: None,
        };
        match view.state {
            PromiseState::Pending { .. } => response.state = pb::PromiseStatus::Pending as i32,
            PromiseState::Resolved { value, .. } => {
                response.state = pb::PromiseStatus::Resolved as i32;
                response.value_json = to_vec(&value).map_err(|_| {
                    ControlError::new(
                        ControlErrorCode::Internal,
                        "promise value could not be encoded",
                    )
                })?;
            }
            PromiseState::Rejected { error, .. } => {
                response.state = pb::PromiseStatus::Rejected as i32;
                response.error = Some(pb::PromiseError {
                    code: error.code.as_str().into(),
                    message: error.message,
                });
            }
            PromiseState::Expired { .. } => response.state = pb::PromiseStatus::Expired as i32,
            PromiseState::Cancelled { .. } => {
                response.state = pb::PromiseStatus::Cancelled as i32;
            }
        }
        Ok(response)
    }
}

impl EmbeddedControlHost {
    pub(in crate::embedded_host) async fn handle_settle_promise(
        &self,
        context: ControlRequestContext,
        request: pb::SettlePromiseRequest,
    ) -> Result<pb::SettlePromiseResponse, ControlError> {
        if request.idempotency_key.trim().is_empty() || request.idempotency_key.len() > 256 {
            return Err(ControlError::invalid(
                "idempotency_key must contain 1 to 256 UTF-8 bytes",
            ));
        }
        let max_deadline_ms = self
            .runtime_config
            .integer_at("promises.maxCallbackDeadlineMs")
            .await
            .unwrap_or(MAX_MESSAGE_DEADLINE_MS);
        let deadline = PromiseCallback::deadline(request.deadline_ms, max_deadline_ms)?;
        timeout(deadline, async {
            let scope = request
                .scope
                .clone()
                .ok_or_else(|| ControlError::invalid("scope is required"))?;
            let scope = ControlScope {
                organization: scope.organization,
                namespace: scope.project,
                environment: scope.environment,
            };
            scope.validate().map_err(Self::message_error)?;
            let product_scope = Self::product_scope(&scope)?;
            self.authorize_control_scope(
                &context,
                &scope,
                AuthorizationPermission::WorkflowControl,
                "settle_promise",
            )
            .await?;
            let requests_per_minute = self
                .runtime_config
                .integer_at("promises.maxCallbackRequestsPerMinute")
                .await
                .unwrap_or(100);
            if !self
                .promise_callback_rate_limiter
                .try_acquire(requests_per_minute)
            {
                return Err(PromiseCallback::rate_limited());
            }
            let max_payload_bytes = self
                .runtime_config
                .integer_at("promises.maxCallbackPayloadBytes")
                .await
                .unwrap_or(DEFAULT_MAX_PAYLOAD_BYTES as u64);
            let (outcome, operation) = PromiseCallback::outcome(
                &request,
                usize::try_from(max_payload_bytes).unwrap_or(usize::MAX),
            )?;
            let token =
                PromiseToken::parse(&request.token).map_err(PromiseCallback::settle_error)?;
            let promises = {
                let runtime = self.runtime.read().await;
                runtime.host().ports().promises.clone()
            }
            .ok_or_else(|| {
                PromiseCallback::typed_error(
                    ControlErrorCode::Unavailable,
                    ErrorCode::PromiseDurabilityUnavailable,
                    "durable promise settlement is unavailable",
                )
            })?;
            let promise_context = PromiseCallback::context(&product_scope);
            let receipt = match outcome {
                Outcome::ValueJson(bytes) => {
                    let value = from_slice(&bytes).map_err(|_| {
                        ControlError::invalid("promise settlement value is invalid JSON")
                    })?;
                    promises
                        .resolve_external_idempotent(
                            &promise_context,
                            &token,
                            &request.idempotency_key,
                            &request.content_digest,
                            value,
                        )
                        .await
                }
                Outcome::Error(error) => {
                    let error_event = PromiseCallback::error_event(error)?;
                    promises
                        .reject_external_idempotent(
                            &promise_context,
                            &token,
                            &request.idempotency_key,
                            &request.content_digest,
                            error_event,
                        )
                        .await
                }
            }
            .map_err(PromiseCallback::settle_error)?;
            let state = match operation.as_str() {
                "resolve" => pb::PromiseStatus::Resolved,
                _ => pb::PromiseStatus::Rejected,
            };
            Ok(PromiseCallback::receipt(receipt, state))
        })
        .await
        .map_err(|_| Self::deadline_error())?
    }

    pub(in crate::embedded_host) async fn handle_get_promise(
        &self,
        request_context: ControlRequestContext,
        request: pb::GetPromiseRequest,
    ) -> Result<pb::GetPromiseResponse, ControlError> {
        let max_deadline_ms = self
            .runtime_config
            .integer_at("promises.maxCallbackDeadlineMs")
            .await
            .unwrap_or(MAX_MESSAGE_DEADLINE_MS);
        let deadline = PromiseCallback::deadline(request.deadline_ms, max_deadline_ms)?;
        timeout(deadline, async {
            let (scope, execution) =
                Self::request_scope_execution(request.scope, request.execution)?;
            let promise = DomainPromiseRef::new(execution.clone(), request.name)
                .map_err(Self::message_error)?;
            let product_scope = Self::product_scope(&scope)?;
            self.authorize_control_scope(
                &request_context,
                &scope,
                AuthorizationPermission::WorkflowRead,
                "get_promise",
            )
            .await?;
            let requests_per_minute = self
                .runtime_config
                .integer_at("promises.maxCallbackRequestsPerMinute")
                .await
                .unwrap_or(100);
            if !self
                .promise_callback_rate_limiter
                .try_acquire(requests_per_minute)
            {
                return Err(PromiseCallback::rate_limited());
            }
            let promises = {
                let runtime = self.runtime.read().await;
                runtime.host().ports().promises.clone()
            }
            .ok_or_else(|| {
                PromiseCallback::typed_error(
                    ControlErrorCode::Unavailable,
                    ErrorCode::PromiseDurabilityUnavailable,
                    "durable promise reads are unavailable",
                )
            })?;
            promises
                .peek(&PromiseCallback::context(&product_scope), &promise)
                .await
                .map_err(PromiseCallback::settle_error)?
                .map(PromiseCallback::state)
                .transpose()?
                .ok_or_else(|| {
                    PromiseCallback::typed_error(
                        ControlErrorCode::NotFound,
                        ErrorCode::PromiseNotFound,
                        "promise was not found",
                    )
                })
        })
        .await
        .map_err(|_| Self::deadline_error())?
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use chrono::Utc;
    use serde_json::{Value, json};

    use super::{EmbeddedControlHost, PromiseCallback};
    use crate::domain::context::{ExecutionRef, ProductScope};
    use crate::domain::error::{CoreError, ErrorCode};
    use crate::domain::node::PromiseRef;
    use crate::domain::state::{PromiseState, PromiseToken, PromiseView};
    use crate::domain::utils::CanonicalJson;
    use crate::engine_core::host::HostBuilder;
    use crate::engine_core::internal::FlektorRuntime;
    use crate::protocol_impl::control::{ControlErrorCode, ControlRequestContext};
    use crate::protocol_impl::flektor_control_v1 as pb;
    use crate::protocol_impl::flektor_control_v1::PromiseStatus;
    use crate::protocol_impl::flektor_control_v1::settle_promise_request::Outcome;

    fn callback_request(token: &str, key: &str, value: &Value) -> pb::SettlePromiseRequest {
        let content_digest = PromiseCallback::digest(&json!({"kind": "resolve", "value": value}))
            .expect("callback digest");
        pb::SettlePromiseRequest {
            scope: Some(pb::Scope {
                organization: "test-org".into(),
                project: "commerce".into(),
                environment: "production".into(),
            }),
            token: token.into(),
            idempotency_key: key.into(),
            outcome: Some(Outcome::ValueJson(
                serde_json::to_vec(&value).expect("callback value JSON"),
            )),
            content_digest,
            deadline_ms: 1_000,
        }
    }

    #[test]
    fn promise_outcome_digest_is_independent_of_object_key_order() {
        // Arrange
        let first = json!({"kind": "resolve", "value": {"z": 1, "a": true}});
        let second = json!({"value": {"a": true, "z": 1}, "kind": "resolve"});

        // Act
        let first_digest = PromiseCallback::digest(&first).expect("first digest");
        let second_digest = PromiseCallback::digest(&second).expect("second digest");

        // Assert
        assert_eq!(first_digest, second_digest);
        assert!(first_digest.starts_with("sha256:"));
    }

    #[test]
    fn promise_outcome_digest_matches_the_shared_cross_language_corpus() {
        // Arrange
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../sdk/metadata/conformance/promise-content-digests.json"
        ))
        .expect("promise digest fixture");

        // Act / Assert
        for item in fixture["cases"].as_array().expect("fixture cases") {
            let kind = item["kind"].as_str().expect("case kind");
            let mut material = serde_json::Map::new();
            material.insert("kind".into(), json!(kind));
            for (key, value) in item["outcome"].as_object().expect("case outcome object") {
                material.insert(key.clone(), value.clone());
            }
            let material = Value::Object(material);
            if item["error"] == "unsafe-integer" {
                assert!(
                    CanonicalJson::to_vec(&material).is_err(),
                    "{} must reject unsafe integer input",
                    item["name"].as_str().expect("case name")
                );
                continue;
            }
            let canonical = CanonicalJson::to_vec(&material).expect("canonical promise material");
            assert_eq!(
                canonical,
                item["canonical"]
                    .as_str()
                    .expect("canonical fixture string")
                    .as_bytes(),
                "{} canonical bytes",
                item["name"].as_str().expect("case name")
            );
            assert_eq!(
                PromiseCallback::digest(&material).expect("promise digest"),
                item["digest"].as_str().expect("digest fixture string"),
                "{} digest",
                item["name"].as_str().expect("case name")
            );
        }
    }

    #[test]
    fn unsafe_integer_callback_value_is_rejected_as_invalid_argument() {
        // Arrange
        let request = pb::SettlePromiseRequest {
            outcome: Some(Outcome::ValueJson(
                br#"{"value":9007199254740992}"#.to_vec(),
            )),
            ..Default::default()
        };

        // Act
        let error = PromiseCallback::outcome(&request, 1_024).expect_err("unsafe integer");

        // Assert
        assert_eq!(error.code, ControlErrorCode::InvalidArgument);
        assert_eq!(
            error.message,
            "promise settlement value is outside the canonical JSON profile"
        );
    }

    #[test]
    fn invalid_token_foreign_scope_and_expired_promise_share_the_boundary_error() {
        // Arrange
        let invalid_token = PromiseToken::parse("invalid").expect_err("invalid token is rejected");
        let errors = [
            invalid_token,
            CoreError::PromiseUnauthorized,
            CoreError::PromiseNotFound,
            CoreError::PromiseExpired,
        ];

        // Act
        let mapped: Vec<_> = errors
            .into_iter()
            .map(PromiseCallback::settle_error)
            .collect();

        // Assert
        assert!(mapped.iter().all(|error| {
            error.envelope.code == ErrorCode::PromiseNotSettleable
                && error.message == "promise is not settleable"
        }));
    }

    #[test]
    fn promise_get_projection_does_not_include_a_bearer_token() {
        // Arrange
        let token = "opaque-secret-token";
        let view = PromiseView {
            promise: PromiseRef::new(
                ExecutionRef::new("execution-1", "run-1").expect("execution"),
                "result",
            )
            .expect("promise"),
            state: PromiseState::pending(),
            created_at: Utc::now(),
            expires_at: None,
        };

        // Act
        let response = PromiseCallback::state(view).expect("promise response");
        let encoded = serde_json::to_string(&response).expect("encoded response");

        // Assert
        assert_eq!(response.state, PromiseStatus::Pending as i32);
        assert!(!encoded.contains(token));
    }

    #[test]
    fn callback_payload_limit_returns_a_typed_error() {
        // Arrange
        let request = pb::SettlePromiseRequest {
            outcome: Some(Outcome::ValueJson(vec![b' '; 4])),
            ..pb::SettlePromiseRequest::default()
        };

        // Act
        let error = PromiseCallback::outcome(&request, 3).expect_err("payload exceeds limit");

        // Assert
        assert_eq!(error.envelope.code, ErrorCode::PayloadTooLarge);
        assert_eq!(error.code, ControlErrorCode::ResourceExhausted);
    }

    #[test]
    fn callback_rate_error_is_retryable_and_typed() {
        // Arrange
        let expected = ErrorCode::PromiseRateLimited;

        // Act
        let error = PromiseCallback::rate_limited();

        // Assert
        assert_eq!(error.envelope.code, expected);
        assert!(error.envelope.code.class().retryable);
        assert!(!error.envelope.code.class().terminal);
    }

    #[test]
    fn callback_deadline_uses_configured_default_and_rejects_values_above_it() {
        // Arrange
        let maximum_ms = 2_000;

        // Act
        let default = PromiseCallback::deadline(0, maximum_ms).expect("default deadline");
        let explicit = PromiseCallback::deadline(1_500, maximum_ms).expect("explicit deadline");
        let excessive = PromiseCallback::deadline(2_001, maximum_ms);

        // Assert
        assert_eq!(default, Duration::from_millis(maximum_ms));
        assert_eq!(explicit, Duration::from_millis(1_500));
        assert!(excessive.is_err());
    }

    #[tokio::test]
    async fn authenticated_callback_settles_the_provider_without_committing_an_execution_journal() {
        // Arrange
        let bearer = "a".repeat(64);
        let host = EmbeddedControlHost::new(bearer.clone()).expect("in-memory Host");
        host.grant_test_organization(&bearer, "test-org");
        let product_scope =
            ProductScope::new("test-org", "commerce", "production").expect("product scope");
        let context = PromiseCallback::context(&product_scope);
        let execution = ExecutionRef::new("execution-3", "run-3").expect("execution");
        let promise = PromiseRef::new(execution.clone(), "payment-approved").expect("promise");
        let promises = {
            let runtime = host.runtime.read().await;
            runtime
                .host()
                .ports()
                .promises
                .clone()
                .expect("in-memory promise provider")
        };
        let (_, token) = promises
            .create(&context, promise.clone(), None)
            .await
            .expect("create volatile promise");
        let token = token.expect("initial callback token");
        let cleanup = host
            .volatile_cleanup()
            .await
            .expect("in-memory cleanup inventory");
        let request = callback_request(token.as_str(), "callback-1", &json!({"approved": true}));
        let control_context = ControlRequestContext {
            authorization: Some(format!("Bearer {bearer}")),
        };

        // Act
        let receipt = host
            .handle_settle_promise(control_context, request)
            .await
            .expect("settle through ControlService owner");
        let view = promises
            .peek(&context, &promise)
            .await
            .expect("read volatile promise")
            .expect("settled promise view");

        // Assert
        assert_eq!(receipt.state, pb::PromiseStatus::Resolved as i32);
        assert!(!receipt.duplicate);
        assert!(matches!(view.state, PromiseState::Resolved { .. }));
        assert_eq!(cleanup.store().commit_attempts(), 0);
        assert_eq!(cleanup.store().event_count(), 0);
    }

    #[tokio::test]
    async fn unknown_callback_token_uses_the_redacted_boundary() {
        // Arrange
        let bearer = "b".repeat(64);
        let host = EmbeddedControlHost::new(bearer.clone()).expect("in-memory Host");
        host.grant_test_organization(&bearer, "test-org");
        let unknown_token = "c".repeat(PromiseToken::BYTES * 2);
        let value = json!({"private": "callback-payload"});
        let request = callback_request(&unknown_token, "sensitive-callback-key", &value);
        let context = ControlRequestContext {
            authorization: Some(format!("Bearer {bearer}")),
        };

        // Act
        let error = host
            .handle_settle_promise(context, request)
            .await
            .expect_err("unknown bearer cannot settle a promise");
        let encoded = serde_json::to_string(&error.envelope).expect("safe error envelope");

        // Assert
        assert_eq!(error.envelope.code, ErrorCode::PromiseNotSettleable);
        assert_eq!(error.message, "promise is not settleable");
        assert!(!encoded.contains(&unknown_token));
        assert!(!encoded.contains("callback-payload"));
        assert!(!encoded.contains("sensitive-callback-key"));
    }

    #[tokio::test]
    async fn callback_without_a_promise_authority_returns_the_durability_error() {
        // Arrange
        let bearer = "d".repeat(64);
        let runtime =
            FlektorRuntime::from_host(HostBuilder::new().build().expect("authority-free Host"))
                .expect("runtime");
        let host = EmbeddedControlHost::from_runtime(bearer.clone(), runtime)
            .expect("embedded ControlService");
        host.grant_test_organization(&bearer, "test-org");
        let token = "e".repeat(PromiseToken::BYTES * 2);
        let request = callback_request(&token, "callback-without-authority", &json!({"ok": true}));
        let context = ControlRequestContext {
            authorization: Some(format!("Bearer {bearer}")),
        };

        // Act
        let error = host
            .handle_settle_promise(context, request)
            .await
            .expect_err("settlement requiring recovery needs a promise authority");

        // Assert
        assert_eq!(error.code, ControlErrorCode::Unavailable);
        assert_eq!(error.envelope.code, ErrorCode::PromiseDurabilityUnavailable);
    }
}
